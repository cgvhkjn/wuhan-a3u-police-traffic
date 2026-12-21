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
    ApprovedActionUnit,
    AuditLogEntry,
    EmergencyState,
    HallQueryRequest,
    HallQueryResult,
    HDSAlert,
    NavLocalizationProof,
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
    """吴鑫（src/adapters/）：对应 AimDK MotionCommandService/SendMotionCommand。

    三态回执语义（A02 / P1-R09）：
    - 字面 `True`（或 `(True, ...)`）：明确受理；
    - 字面 `False`（或 `(False, reason)` 且 `reason` 非 `"UNCONFIRMED"`/`"CANCELLED"`）：明确拒绝；
    - `(False, "CANCELLED")`：提交临界区前被取消，不播放关联语音、不留未知锁；
    - `(False, "UNCONFIRMED")`、抛出异常或返回非布尔值：判定 `motion_unknown=True`，严禁继续播音或重派。
    """

    def play_motion(
        self, motion_id: str, duration_ms: int, auto_reset: bool = True
    ) -> bool | tuple[bool, str]: ...
    def pause_motion(self, motion_id: str) -> bool: ...
    def reset_motion(self, motion_id: str = "") -> bool: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class MotionCancelScopePort(Protocol):
    """吴鑫（src/adapters/）动作端口可选取消域协议（A01）：将编排控制代次失效信号透传至提交点。

    实现方应在进入底层传输（如 `post_json`）临界区前检查当前绑定的 `is_cancelled()`：
    - 提交前已取消时拒绝下发并返回 `(False, "CANCELLED")`（编排层不播放关联语音、不留未知锁）；
    - 已进入传输但超时/异常/响应缺失状态字段时，应抛出异常或返回 `(False, "UNCONFIRMED")`。
    """

    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> AbstractContextManager[None]: ...


@runtime_checkable
class MotionActionMatchPort(Protocol):
    """吴鑫（src/adapters/）动作端口可选审核动作-录音匹配校验协议（C09）。

    可选只读布尔属性 `has_explicit_action_manifest: bool`：
    - `True` 表示端口已绑定显式审核动作清单，编排在派发前必须强制校验 `matches_action(unit) is True`；
    - `False` 表示端口未绑定显式动作清单（如模板默认装配或单元测试替身），不将“未绑定”误判为“内容不匹配”。
    """

    def matches_action(self, unit: ApprovedActionUnit) -> bool:
        """无副作用核验目标动作与离线音频是否属于同一份已审核映射；显式绑定时非字面 True 或异常一律拒发。"""
        ...


@runtime_checkable
class RobotAudioPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK TTSService & HalAudioService。

    公开属性约定（C11）：适配器应暴露公开只读布尔属性 `tts_online: bool`（不再依赖私有 `_tts_online`）。
    """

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
class NavReadinessPort(Protocol):
    """吴鑫（src/adapters/）导航端口可选重定位与同图准入证明协议（S01–S08）。

    hardware 模式派发巡逻导航前，编排层要求适配器提供可信、同站、同图且新鲜的重定位证明；
    未实现本协议、返回 None、`localized` 非字面 True、地图/站点不匹配或证明过期时，零规划请求拦截。
    """

    def get_localization_proof(self) -> NavLocalizationProof | None: ...


@runtime_checkable
class NavUnknownClearancePort(Protocol):
    """吴鑫（src/adapters/）导航端口可选未知提交人工核销协议（C08 · P0）。

    跨组核销顺序约定：
    1. 编排层完成操作员具名身份、服务端鉴权、事件绑定、核查依据与待核清存在性校验；
    2. 读取 `get_pending_unknown_nav()` 获取待核清记录（含本地 `event_id`、目标点/位姿、原因）；
    3. 调用 `acknowledge_unknown_submission_cleared(event_id=..., operator_id=..., evidence=..., now_ms=...)`；
    4. 仅当适配器返回字面 `True` 且期间无新安全风险时，编排层方可结算自身未知锁并写入 `CLEARED` 审计。
    """

    def get_pending_unknown_nav(self) -> dict[str, Any] | None: ...

    def acknowledge_unknown_submission_cleared(
        self,
        *,
        event_id: str,
        operator_id: str,
        evidence: str,
        now_ms: int,
    ) -> bool: ...


@runtime_checkable
class RobotSafetyPort(Protocol):
    """吴鑫（src/adapters/）：对应 AimDK HalEmergencyService & HDSService。"""

    def trigger_software_estop(self) -> bool: ...
    def get_emergency_state(self) -> EmergencyState: ...
    def get_active_alerts(self) -> list[HDSAlert]: ...


@runtime_checkable
class SoftwareEstopReleasePort(Protocol):
    """吴鑫（src/adapters/）安全端口可选软件急停受控解除协议（C07 · P0）。

    跨组恢复顺序约定：
    授权及当前事件凭据校验、本地停机核清、确认无硬急停及阻断告警后，由编排层在显式绑定当前 `event_id` 时调用 `release_software_estop()`；
    返回 `True` 仅表示解除请求已受理，编排层必须随后获取解除后的新鲜设备安全态确认解除完成，
    并完成全量必需端口复检与提交前本地安全态复核后，方可恢复 `IDLE`。
    适配器应暴露以下可选只读布尔属性以防止重复发送或被拒后自动重发：
    - `software_estop_release_pending: bool`（解除已受理、等待设备回读确认）；
    - `software_estop_release_failed: bool`（本轮锁存期间已尝试解除但被拒绝/冲突，需重新排查后显式触发，禁止普通 `confirm_recovery` 自动重发）。
    """

    def release_software_estop(self) -> bool: ...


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
    """汪佩琦（src/hall_service/）可选站点隔离与正式准入扩展协议（C01 / P0-R09 / P1-10 / P1-R16）。"""

    def supports_site(self, site_id: str) -> bool: ...
    def query_approved_kb_for_site(
        self, req: HallQueryRequest, threshold: float, *, site_id: str
    ) -> HallQueryResult: ...
    def health_check(self) -> bool: ...


@runtime_checkable
class HallKnowledgeSiteCountPort(Protocol):
    """汪佩琦（src/hall_service/）多站点正式知识库按站计数扩展协议（C01 · P0）。

    当正式知识库未预绑定单一站点（`site_id=None`）时，应暴露 `site_doc_count(site_id)`（及可选 `site_health_check(site_id)`），
    保证计数、健康检查与查询使用同一可信站点范围，不依赖隐式 ContextVar 侧信道。
    """

    def site_doc_count(self, site_id: str) -> int: ...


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
    """尹文卓（src/perception/）：基于交警离线红绿灯方案库的态势研判与模拟配时建议。

    参考时钟约定（C13）：实现方可通过构造注入 `clock_ms_fn` 或在 `recommend_plan` 接受可选关键字
    `now_ms: int | None = None` 对齐虚拟回放时钟；编排层会在签名支持时自动传入 `now_ms=now_ms`。
    """

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation: ...
