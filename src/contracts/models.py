"""全局强类型领域模型与合规/安全约束（Pydantic v2）。"""

from __future__ import annotations

from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class SceneMode(str, Enum):
    IDLE = "IDLE"
    SELF_CHECK = "SELF_CHECK"
    HALL_SERVICE = "HALL_SERVICE"
    TRAFFIC_PUBLICITY = "TRAFFIC_PUBLICITY"
    VIOLATION_ALERT = "VIOLATION_ALERT"
    PATROL = "PATROL"
    CHECK_ASSIST = "CHECK_ASSIST"
    RECON = "RECON"
    TRAFFIC_TIMING = "TRAFFIC_TIMING"
    PAUSED = "PAUSED"
    MANUAL_OVERRIDE = "MANUAL_OVERRIDE"
    ESTOP = "ESTOP"
    FAULT = "FAULT"


class ControlOwner(str, Enum):
    AUTO = "AUTO"
    HUMAN = "HUMAN"


class LampPhase(str, Enum):
    RED = "RED"
    GREEN = "GREEN"
    YELLOW = "YELLOW"
    UNKNOWN = "UNKNOWN"
    ANY = "ANY"


class TTSStatus(str, Enum):
    UNKNOWN = "TTSStatusType_Unknown"
    BEGIN = "TTSStatusType_Begin"
    PLAYING = "TTSStatusType_Playing"
    END = "TTSStatusType_End"
    STOP = "TTSStatusType_Stop"
    ERROR = "TTSStatusType_Error"
    IN_QUE = "TTSStatusType_InQue"
    NOT_IN_QUE = "TTSStatusType_NOTInQue"


class NavTaskState(str, Enum):
    UNDEFINED = "PncServiceState_UNDEFINED"
    IDLE = "PncServiceState_IDLE"
    RUNNING = "PncServiceState_RUNNING"
    PAUSED = "PncServiceState_PAUSED"
    SUCCESS = "PncServiceState_SUCCESS"
    FAILED = "PncServiceState_FAILED"


class AlertLevel(str, Enum):
    UNDEFINED = "AlertLevel_UNDEFINED"
    H1_FATAL = "AlertLevel_H1_FATAL"
    H3_ERROR = "AlertLevel_H3_ERROR"
    H4_WARNING = "AlertLevel_H4_WARNING"
    H5_EVENT = "AlertLevel_H5_EVENT"
    H5_TRIVIAL = "AlertLevel_H5_TRIVIAL"
    H5_STATUS = "AlertLevel_H5_STATUS"


class EventType(str, Enum):
    NO_HELMET = "NO_HELMET"
    RED_LIGHT_RUN = "RED_LIGHT_RUN"
    WRONG_WAY = "WRONG_WAY"
    LINE_CROSSING = "LINE_CROSSING"
    ILLEGAL_PASSENGER = "ILLEGAL_PASSENGER"
    LANE_OBSTRUCTION = "LANE_OBSTRUCTION"
    CROWD_CONGESTION = "CROWD_CONGESTION"
    LINE_PRESSING = "LINE_PRESSING"


class QueueSource(str, Enum):
    API = "api"
    MANUAL = "manual"


class ComplianceConfig(BaseModel):
    """赛题合规红线硬约束：任意违规开关均在加载阶段直接拒绝。"""

    allow_real_traffic_command: bool = False
    allow_identity_recognition: bool = False
    allow_auto_enforcement: bool = False
    allow_real_signal_control: bool = False
    allow_police_intranet_link: bool = False
    require_human_review: bool = True

    @model_validator(mode="after")
    def enforce_hard_redlines(self) -> "ComplianceConfig":
        if self.allow_real_traffic_command:
            raise ValueError("合规红线禁止：不得向真实开放道路车流发出指挥指令")
        if self.allow_identity_recognition:
            raise ValueError("合规红线禁止：不得开展人脸/车牌等身份识别")
        if self.allow_auto_enforcement:
            raise ValueError("合规红线禁止：不得进行自动执法")
        if self.allow_real_signal_control:
            raise ValueError("合规红线禁止：不得接入或改变真实道路信号控制系统")
        if not self.require_human_review:
            raise ValueError("合规红线禁止：业务审核、线索复核与处置必须保留人工确认")
        return self


class AimDKEndpointsConfig(BaseModel):
    """远征 A3 Ultra AimDK V3.3 默认三机通信端点。"""

    hdu_ip: str = "10.42.10.10"
    adu_ip: str = "10.42.10.11"
    mdu_ip: str = "10.42.10.12"
    tts_rpc_port: int = 59301
    hal_audio_rpc_port: int = 56666
    volume_rpc_port: int = 51048
    pnc_rpc_port: int = 53176
    estop_rpc_port: int = 56422
    motion_rpc_port: int = 56444
    hds_rpc_port: int = 50587
    skill_rpc_port: int = 52893
    ros_domain_id: int = 232
    ros_discovery_server: str = "10.42.10.10:11811;10.42.10.12:11811"


class PollingGuardConfig(BaseModel):
    """AimDK V3.3 二次开发轮询频率安全硬限制。"""

    alert_poll_interval_sec: float = Field(default=5.0, ge=5.0)
    audio_poll_interval_sec: float = Field(default=1.25, ge=1.1)
    nav_poll_interval_sec: float = Field(default=1.25, ge=1.1)


class WindowInfo(BaseModel):
    window_id: str
    label: str
    direction_hint: str


class PatrolWaypoint(BaseModel):
    """本站允许派发的自主巡逻航点白名单条目（S01–S08）。"""

    target_id: int
    name: str = ""
    x: float | None = None
    y: float | None = None
    angle: float | None = None

    @field_validator("target_id", mode="before")
    @classmethod
    def _require_int_target_id(cls, value: Any) -> int:
        if type(value) is not int or value <= 0:
            raise ValueError("巡逻航点 target_id 必须为正整数")
        return value


class PatrolConfig(BaseModel):
    """站点声明式自主巡逻地图与允许航点白名单（S01–S08）。"""

    map_id: int | None = None
    route_id: str = ""
    waypoints: list[PatrolWaypoint] = Field(default_factory=list)

    @field_validator("map_id", mode="before")
    @classmethod
    def _require_optional_int_map_id(cls, value: Any) -> int | None:
        if value is None:
            return None
        if type(value) is not int or value <= 0:
            raise ValueError("巡逻配置 map_id 必须为正整数")
        return value


class NavLocalizationProof(BaseModel):
    """硬件模式自主巡逻导航派发前的可信重定位与同图证明（S01–S08）。"""

    localized: bool
    map_id: int
    site_id: str = ""
    observed_at_ms: int
    source: str = ""
    max_age_ms: int = Field(default=10_000, gt=0)

    @field_validator("localized", mode="before")
    @classmethod
    def _require_strict_bool_localized(cls, value: Any) -> bool:
        if type(value) is not bool:
            raise ValueError("重定位证明 localized 必须为字面 bool")
        return value

    @field_validator("map_id", "observed_at_ms", mode="before")
    @classmethod
    def _require_strict_int_fields(cls, value: Any) -> int:
        if type(value) is not int:
            raise ValueError("重定位证明 map_id 与 observed_at_ms 必须为严格整数")
        return value


class SiteConfig(BaseModel):
    """跨点位声明式站点配置（支持 04-12 配置化迁移）。"""

    site_id: str
    site_name: str
    robot_model: str = "远征A3 Ultra（开发版）"
    mode: Literal["simulation", "hardware"] = "simulation"
    network_mode: str = "offline_lan"
    indoor_floor_protection_required: bool = True
    outdoor_slope_present: bool = False
    signal_ttl_sec: float = Field(default=3.0, gt=0.0)
    prefer_offline_audio: bool = True
    hall_audio_muted: bool = False
    hall_fallback_audio_file: str = ""
    hall_doc_audio_map: dict[str, str] = Field(default_factory=dict)
    dedup_window_sec: float = Field(default=10.0, ge=0.0)
    fallback_threshold: float = Field(default=0.65, ge=0.0, le=1.0)
    compliance: ComplianceConfig = Field(default_factory=ComplianceConfig)
    aimdk: AimDKEndpointsConfig = Field(default_factory=AimDKEndpointsConfig)
    polling_guard: PollingGuardConfig = Field(default_factory=PollingGuardConfig)
    windows: list[WindowInfo] = Field(default_factory=list)
    patrol: PatrolConfig | None = None


class ApprovedActionUnit(BaseModel):
    """经交警审核的标准手势 + 交通安全宣传话术绑定单元。"""

    action_id: str
    name: str
    lamp_phase: LampPhase = LampPhase.ANY
    motion_id: str
    duration_ms: int = Field(gt=0, le=60000)
    tts_text: str
    offline_audio_file: str
    approved_by: str

    @field_validator("tts_text")
    @classmethod
    def check_tts_byte_limit(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("话术文本不能为空")
        if len(value.encode("utf-8")) > 1024:
            raise ValueError("AimDK PlayTTS 限制单次文本 ≤ 1024 字节")
        return value

    @field_validator("offline_audio_file")
    @classmethod
    def check_offline_audio(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("无网场景要求必须配置离线音频文件（.pcm 或 .wav）")
        return value


class SignalLampState(BaseModel):
    """测试信号灯状态（含时间戳，用于新鲜度校验）。"""

    phase: LampPhase
    timestamp_ms: int
    source: str = "mock"
    is_valid: bool = True

    def is_fresh(self, now_ms: int, ttl_sec: float) -> bool:
        if not self.is_valid or self.phase == LampPhase.UNKNOWN:
            return False
        age_ms = now_ms - self.timestamp_ms
        return 0 <= age_ms <= int(ttl_sec * 1000)


class AuthorizedCommand(BaseModel):
    """执勤/操作员下发的授权人工指令。"""

    command_id: str
    operator_id: str
    target_phase: LampPhase | None = None
    action_id: str | None = None
    issued_at_ms: int
    authorized: bool = True


class VisionEvent(BaseModel):
    """视觉事件（禁止携带任何身份识别字段）。"""

    model_config = ConfigDict(extra="forbid")

    event_type: EventType
    zone_id: str
    track_id: str = Field(description="匿名目标跟踪编号，严禁填入姓名/人脸ID/车牌号")
    confidence: float = Field(ge=0.0, le=1.0)
    timestamp_ms: int
    snapshot_ref: str = ""
    description: str = ""


class HallQueryRequest(BaseModel):
    query_text: str
    session_id: str = "default"
    timestamp_ms: int


class HallQueryResult(BaseModel):
    answer_text: str
    confidence: float = Field(ge=0.0, le=1.0)
    matched_doc_ids: list[str] = Field(default_factory=list)
    selected_doc_id: str = ""
    site_id: str = ""
    checklist_items: list[str] = Field(default_factory=list)
    needs_human_review: bool = False
    fallback_reason: str = ""
    offline_audio_file: str = ""
    block_reason: str = ""


class QueueCallRecord(BaseModel):
    ticket_no: str
    window_id: str
    source: QueueSource
    timestamp_ms: int
    operator_id: str = ""


class TrafficFlowSnapshot(BaseModel):
    """匿名汇总车流与通行态势快照（对应 WH-P1 与江岸大队离线配时需求）。"""

    intersection_id: str
    period_label: str
    main_queue_len: int = Field(ge=0)
    branch_queue_len: int = Field(ge=0)
    pedestrian_count: int = Field(ge=0)
    obstruction_detected: bool = False
    line_pressing_count: int = Field(default=0, ge=0)
    timestamp_ms: int
    source_site_id: str = ""


class TimingPlanOption(BaseModel):
    plan_id: str
    name: str
    intersection_id: str = ""
    applicable_periods: list[str] = Field(default_factory=list)
    cycle_sec: int = Field(gt=0)
    main_green_sec: int = Field(gt=0)
    branch_green_sec: int = Field(gt=0)
    pedestrian_green_sec: int = Field(gt=0)
    trigger_conditions: dict[str, Any] = Field(default_factory=dict)
    rationale: str = ""

    @model_validator(mode="after")
    def validate_phase_budget(self) -> "TimingPlanOption":
        total_green = self.main_green_sec + self.branch_green_sec + self.pedestrian_green_sec
        if total_green > self.cycle_sec:
            raise ValueError(
                f"配时方案 {self.plan_id} 相位绿灯合计 {total_green}s 超过周期 {self.cycle_sec}s"
            )
        return self


class TimingRecommendation(BaseModel):
    intersection_id: str
    recommended_plan_id: str
    recommended_plan_name: str
    rationale: str
    simulation_only: bool = True
    estimated_queue_reduction_pct: float = 0.0

    @model_validator(mode="after")
    def ensure_simulation_only(self) -> "TimingRecommendation":
        if not self.simulation_only:
            raise ValueError("信号配时建议仅限模拟验证，禁止接入真实信号控制系统")
        return self


ANCILLARY_EMERGENCY_ALARM_FIELDS: tuple[str, ...] = (
    # TOF 7 路告警
    "front_left_tof_alarm",
    "front_right_tof_alarm",
    "right_front_tof_alarm",
    "right_back_tof_alarm",
    "back_tof_alarm",
    "left_back_tof_alarm",
    "left_front_tof_alarm",
    # 传感器 6 路告警
    "left_front_sensor_alarm",
    "right_front_sensor_alarm",
    "left_sensor_alarm",
    "right_sensor_alarm",
    "left_back_sensor_alarm",
    "right_back_sensor_alarm",
    # 限位 3 路告警
    "lift_upper_limit_alarm",
    "lift_lower_limit_alarm",
    "tray_limit_alarm",
)


class EmergencyState(BaseModel):
    """对齐 AimDK /hal_state/emergency 状态通道（含 3 路急停 + 16 路附加告警，S16–S18）。"""

    reason: str = "Reason_UNDEFINED"
    wired_emergency_stop: bool = False
    wireless_emergency_stop: bool = False
    software_emergency_stop: bool = False
    # TOF 7 路附加告警（仅追溯保留，不武断推断为急停）
    front_left_tof_alarm: bool = False
    front_right_tof_alarm: bool = False
    right_front_tof_alarm: bool = False
    right_back_tof_alarm: bool = False
    back_tof_alarm: bool = False
    left_back_tof_alarm: bool = False
    left_front_tof_alarm: bool = False
    # 传感器 6 路附加告警
    left_front_sensor_alarm: bool = False
    right_front_sensor_alarm: bool = False
    left_sensor_alarm: bool = False
    right_sensor_alarm: bool = False
    left_back_sensor_alarm: bool = False
    right_back_sensor_alarm: bool = False
    # 限位 3 路附加告警
    lift_upper_limit_alarm: bool = False
    lift_lower_limit_alarm: bool = False
    tray_limit_alarm: bool = False

    @field_validator(
        "wired_emergency_stop",
        "wireless_emergency_stop",
        "software_emergency_stop",
        *ANCILLARY_EMERGENCY_ALARM_FIELDS,
        mode="before",
    )
    @classmethod
    def _require_strict_bool_channel(cls, value: Any) -> bool:
        if type(value) is not bool:
            raise ValueError(f"EmergencyState 告警通道字段必须为字面 bool，收到 {type(value).__name__}")
        return value

    @property
    def is_triggered(self) -> bool:
        return (
            self.wired_emergency_stop
            or self.wireless_emergency_stop
            or self.software_emergency_stop
        )

    @property
    def active_ancillary_alarms(self) -> tuple[str, ...]:
        """返回当前置位的 16 路附加告警通道名称元组（按协议定义顺序）。"""
        return tuple(
            name for name in ANCILLARY_EMERGENCY_ALARM_FIELDS if getattr(self, name) is True
        )


class HDSAlert(BaseModel):
    """对齐 AimDK HDSService/GetAlertList 告警条目。"""

    alert_id: str
    alert_code: str
    level: AlertLevel
    state: str = "AlertState_ACTIVE"
    description: str = ""


class SafetySnapshot(BaseModel):
    """安全通道单次原子快照（配合 P0-01 / P0-R01 / P1-R19 / P1-R20）。

    生产方：吴鑫（src/adapters/a3u_safety.py）。
    消费方：任玉印（src/orchestrator/state_machine.py）。
    严格约束（P1-R19）：
    - `healthy`、`emergency_state`、`snapshot_seq` 必填且强类型，禁止无参默认构造充当健康证据；
    - `snapshot_seq` 必须为严格正整数（>= 1，禁止 bool），且单调递增；
    - `pending_critical_alerts` 保存已读到但尚未经编排确认消费的关键告警（A2000003 / H1_FATAL），
      仅当本轮处置者完成全部本地停机核清后调用 `acknowledge_critical_alerts(snapshot_seq)` 方可释放；
    - `sw_event_id` / `hw_event_id` 与 PR #41 的 `pending_software_estop_id` / `pending_hardware_estop_id` 等价。
    """

    model_config = ConfigDict(extra="forbid")

    healthy: bool
    emergency_state: EmergencyState
    active_alerts: list[HDSAlert] = Field(default_factory=list)
    pending_critical_alerts: list[HDSAlert] = Field(default_factory=list)
    snapshot_seq: int
    hds_rate_limited: bool = False
    risk_version: int | None = None
    sw_event_id: str | None = None
    hw_event_id: str | None = None
    observed_monotonic_ms: float | None = None

    @field_validator("healthy", "hds_rate_limited", mode="before")
    @classmethod
    def _require_strict_bool(cls, value: Any) -> bool:
        if type(value) is not bool:
            raise ValueError(f"安全快照布尔字段必须为字面 bool，收到 {type(value).__name__}")
        return value

    @field_validator("snapshot_seq", mode="before")
    @classmethod
    def _require_positive_int_seq(cls, value: Any) -> int:
        if type(value) is not int or value < 1:
            raise ValueError("安全快照 snapshot_seq 必须为 >= 1 的严格整数")
        return value

    @field_validator("risk_version", mode="before")
    @classmethod
    def _require_non_negative_risk_version(cls, value: Any) -> int | None:
        if value is None:
            return None
        if type(value) is not int or value < 0:
            raise ValueError("安全快照 risk_version 必须为 >= 0 的严格整数或 None")
        return value

    @field_validator("emergency_state", mode="before")
    @classmethod
    def _require_emergency_state(cls, value: Any) -> Any:
        if not isinstance(value, (EmergencyState, dict)):
            raise ValueError("安全快照缺少有效的 emergency_state")
        return value


class UnknownNavClearanceEvidence(BaseModel):
    """未知/缺号导航人工核销的结构化设备核查证据模型（C08 V2.4）。

    明确责任边界：
    - 编排层负责具名操作员、服务端鉴权、与原始未知提交 `(event_id, map_id, target_id)` 一致性核对及审计持久化；
    - 设备核查来源与物理停止依据由现场或受控控制台提供，仅凭泛化口头文本不足以证明设备已停。
    """

    model_config = ConfigDict(extra="forbid")

    source: Literal["field_verified", "console_telemetry", "simulated_test"]
    event_id: str = Field(min_length=1, max_length=128)
    map_id: int
    target_id: int | None = None
    operator_id: str = Field(min_length=1, max_length=64)
    checked_at_ms: int = Field(ge=0)
    device_status: Literal["stopped", "not_accepted"]
    device_proof: str = Field(min_length=4, max_length=512)
    note: str = Field(default="", max_length=256)

    @field_validator("map_id", "checked_at_ms", mode="before")
    @classmethod
    def _require_strict_int(cls, value: Any) -> int:
        if type(value) is not int:
            raise ValueError("UnknownNavClearanceEvidence 整数字段禁止布尔或非整数类型")
        return value

    @field_validator("target_id", mode="before")
    @classmethod
    def _require_optional_strict_int(cls, value: Any) -> int | None:
        if value is None:
            return None
        if type(value) is not int:
            raise ValueError("UnknownNavClearanceEvidence.target_id 必须为整数或 None")
        return value

    @field_validator("event_id", "operator_id", "device_proof", mode="after")
    @classmethod
    def _require_non_blank_text(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or not cleaned.isprintable():
            raise ValueError("结构化核查证据必填字段不可为空白或含不可打印字符")
        return cleaned

    def to_statement(self) -> str:
        """转换为适配层兼容的规范核查结论文本，保留来源、目标与设备状态。"""
        prefix = {
            "field_verified": "现场",
            "console_telemetry": "人工",
            "simulated_test": "模拟",
        }[self.source]
        target_label = f"目标{self.target_id}" if self.target_id is not None else "缺号任务"
        outcome = "已停止" if self.device_status == "stopped" else "未受理"
        return f"{prefix}已核实{target_label}{outcome}"


class SelfCheckReport(BaseModel):
    passed: bool
    checks: dict[str, bool]
    details: dict[str, str] = Field(default_factory=dict)


class AuditLogEntry(BaseModel):
    """本地任务与事件审计记录（支持断网留存、去重补传与人工环节如实标注）。"""

    event_id: str
    timestamp_ms: int
    site_id: str
    scene: SceneMode
    category: str
    summary: str
    result: str
    trace_id: str = ""
    snapshot_ref: str = ""
    human_review_required: bool = False
    human_annotation: str = ""
    synced: bool = False
    metadata: dict[str, Any] = Field(default_factory=dict)
