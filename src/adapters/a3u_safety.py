"""远征 A3 Ultra 急停控制与健康诊断适配器（实现 RobotSafetyPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.4 与 7.7 节：
- 主动软件急停：ADU:56422 HalEmergencyService/SetEmergencyCommand；
- HDS 告警列表：MDU:50587 HDSService/GetAlertList，严格受 <= 0.2 Hz（>= 5.0 s）门控保护；
- 显式识别 `alert_code == "A2000003"`（急停拍下，官方等级为 AlertLevel_H5_STATUS）与 `AlertLevel_H1_FATAL`；
- 支持 ROS 2 `/hal_state/emergency/pb_3Aaimdk_2Eprotocol_2EEmergencyStateChannel` 实时状态注入；
  对 ROS 载荷做严格布尔校验与 TTL 过期检查，过期后平滑交由 HDS 校验（HDS 离线时仍由 fail-closed 兜底）。
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from typing import Any, Callable

from pydantic import BaseModel, ConfigDict, Field, StrictBool, create_model

from contracts import models
from contracts.models import (
    AimDKEndpointsConfig,
    AlertLevel,
    EmergencyState,
    HDSAlert,
    PollingGuardConfig,
)
from .rpc_client import AimDKRpcClient, MinIntervalGate, RpcHandoff

logger = logging.getLogger(__name__)

COMMON_STATE_SUCCESS = "CommonState_SUCCESS"
ALERT_STATE_ACTIVE = "AlertState_ACTIVE"
ALERT_STATE_CLEARED = "AlertState_CLEARED"
ALERT_STATE_UNDEFINED = "AlertState_UNDEFINED"
_VALID_ALERT_STATES = (
    ALERT_STATE_ACTIVE,
    ALERT_STATE_CLEARED,
    ALERT_STATE_UNDEFINED,
)
ESTOP_ALERT_CODE = "A2000003"
_MAX_PENDING_ALERTS = 64
REASON_SAFETY_MONITOR_UNAVAILABLE = "Reason_SAFETY_MONITOR_UNAVAILABLE"
ROS_EMERGENCY_TOPIC = "/hal_state/emergency/pb_3Aaimdk_2Eprotocol_2EEmergencyStateChannel"
_REQUIRED_ROS_BOOL_FIELDS = (
    "wired_emergency_stop",
    "wireless_emergency_stop",
    "software_emergency_stop",
)

# #43 提供正式字段。旧分支仅在适配器内扩展模型，避免 Pydantic 静默丢弃告警。
if hasattr(models, "ANCILLARY_EMERGENCY_ALARM_FIELDS"):
    _ALARM_FIELDS = models.ANCILLARY_EMERGENCY_ALARM_FIELDS
    _RosEmergencyState = EmergencyState
else:
    _ALARM_FIELDS = (
        "front_left_tof_alarm", "front_right_tof_alarm", "right_front_tof_alarm",
        "right_back_tof_alarm", "back_tof_alarm", "left_back_tof_alarm",
        "left_front_tof_alarm", "left_front_sensor_alarm", "right_front_sensor_alarm",
        "left_sensor_alarm", "right_sensor_alarm", "left_back_sensor_alarm",
        "right_back_sensor_alarm", "lift_upper_limit_alarm", "lift_lower_limit_alarm",
        "tray_limit_alarm",
    )

    class _LegacyRosState(EmergencyState):
        @property
        def active_ancillary_alarms(self) -> tuple[str, ...]:
            return tuple(name for name in _ALARM_FIELDS if getattr(self, name))

    _RosEmergencyState = create_model(
        "_RosEmergencyState", __base__=_LegacyRosState,
        **{name: (StrictBool, False) for name in _ALARM_FIELDS},
    )


def _as_clean_str(value: Any) -> str:
    """安全将非 None 值转为去空白字符串，避免 JSON null 变成字面量 'None'。"""
    if value is None:
        return ""
    return str(value).strip()


def is_blocking_alert(alert: HDSAlert) -> bool:
    """活动或未确认的急停与致命告警均阻止恢复，不能据此推断设备已停机。"""
    return alert.state != ALERT_STATE_CLEARED and (
        alert.alert_code == ESTOP_ALERT_CODE or alert.level == AlertLevel.H1_FATAL
    )


class AdapterSnapshot(getattr(models, "SafetySnapshot", BaseModel)):
    """#43 有公共快照时继承它，旧主干仍可独立使用。所有字段必须显式填写。"""

    model_config = ConfigDict(extra="forbid")
    healthy: bool
    emergency_state: EmergencyState
    active_alerts: list[HDSAlert]
    pending_critical_alerts: list[HDSAlert]
    snapshot_seq: int = Field(strict=True, ge=1)
    hds_rate_limited: bool
    risk_version: int = Field(exclude=True)
    hw_event_id: str | None
    sw_event_id: str | None

    # 旧调用者只读别名，不向 #43 的严格契约序列化额外字段。
    @property
    def hardware_event_id(self) -> str | None:
        return self.hw_event_id

    @property
    def software_event_id(self) -> str | None:
        return self.sw_event_id


class A3USafetyAdapter:
    """AimDK V3.3 急停与 HDS 健康诊断真机适配器（对应 RobotSafetyPort）。"""

    has_internal_rate_limit = True

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        polling_guard: PollingGuardConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        monotonic_fn: Callable[[], float] | None = None,
        fail_closed_on_hds_error: bool = True,
        ros_state_ttl_sec: float = 5.0,
    ) -> None:
        if ros_state_ttl_sec <= 0:
            raise ValueError("ros_state_ttl_sec 必须大于 0")
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._guard = polling_guard or PollingGuardConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        self._monotonic = monotonic_fn or time.monotonic
        self._fail_closed_on_hds_error = bool(fail_closed_on_hds_error)
        self._ros_state_ttl_sec = float(ros_state_ttl_sec)

        self._estop_url = (
            f"http://{self._endpoints.adu_ip}:{self._endpoints.estop_rpc_port}"
            "/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand"
        )
        self._hds_url = (
            f"http://{self._endpoints.mdu_ip}:{self._endpoints.hds_rpc_port}"
            "/rpc/aimdk.protocol.HDSService/GetAlertList"
        )

        # 严格守卫 <= 0.2 Hz 轮询红线（默认 >= 5.0 s）
        self._hds_gate = MinIntervalGate(
            self._guard.alert_poll_interval_sec,
            monotonic_fn=self._monotonic,
        )
        self._hds_gate.bind(self._client, self._hds_url, 5.0)
        self._lock = threading.Lock()
        self._cached_alerts: list[HDSAlert] = []
        self._last_confirmed_alerts: list[HDSAlert] = []
        self._hds_available: bool | None = None
        self._hds_polling = False
        # 设备快照和未处置事件分离。探活和读取都不能代替编排层确认。
        self._pending_alerts: dict[tuple[str, AlertLevel, str], HDSAlert] = {}
        self._hardware_event: str | None = None
        self._software_event: str | None = None
        self._monitor_pending = False
        self._ros_emergency_state: EmergencyState | None = None
        self._ros_state_updated_at: float | None = None
        # 非完整帧只可补充明确置位的急停。每路独立计时，不能延长完整帧的有效期。
        self._ros_stop_only: dict[str, float] = {}
        self._software_estop_latched: bool = False
        self._seq = 1
        # 快照消费与通道处置分开。旧端口只读 get_active_alerts，不积累快照回执。
        self._unacked: dict[tuple[str, AlertLevel, str], tuple[int, HDSAlert]] = {}
        self._snapshot_consumer = False
        self._risk_version = 0
        self._release_handoff: RpcHandoff | None = None
        self._stop_inflight = 0
        self._stopping_events: set[str] = set()
        self._stop_epoch = 0
        # 受理后保留标记，直到新风险使本次解除失效。设备确认仅清除软急停锁存。
        self._release_accepted = False
        self._release_failed = False
        self._software_stop_generation = 0

    @property
    def hds_available(self) -> bool | None:
        """最近一次 HDS 健康查询是否成功（None 表示尚未查询）。"""
        with self._lock:
            return self._hds_available

    @property
    def pending_hardware_estop_id(self) -> str | None:
        """返回尚未确认处置的 A2000003 事件号。读取不清除事件，不触发轮询。"""
        with self._lock:
            return self._hardware_event

    @property
    def pending_software_estop_id(self) -> str | None:
        """供编排层区分持续风险和新风险。仅当次主动软件急停成功回执可确认。"""
        with self._lock:
            return self._software_event

    def acknowledge_hardware_estop(self, event_id: str) -> bool:
        """编排层锁定并完成底层急停处置后确认该事件。不会复位设备或解除当前告警。"""
        with self._lock:
            if (
                not isinstance(event_id, str) or event_id != self._hardware_event
                or self._stop_inflight
            ):
                return False
            self._hardware_event = None
            self._seq += 1
            self._discard_confirmed_locked()
            return True

    def _discard_confirmed_locked(self) -> None:
        """底层急停和致命级别可能同时出现，每条记录须等对应通道全部确认。"""
        self._pending_alerts = {
            key: alert for key, alert in self._pending_alerts.items()
            if (self._hardware_event is not None and alert.alert_code == ESTOP_ALERT_CODE)
            or (self._software_event is not None and alert.level == AlertLevel.H1_FATAL)
        }

    @property
    def _release_pending(self) -> bool:
        """持锁读取。受理后且尚未取得新设备证据时仍须保持锁定。"""
        return self._release_accepted and self._software_estop_latched

    @property
    def software_estop_release_pending(self) -> bool:
        """已受理，等待设备新状态。读取不触发 HDS。"""
        with self._lock:
            return self._release_pending

    @property
    def software_estop_release_failed(self) -> bool:
        """本轮解除曾失败，禁止编排自动重试。显式重试仍须等设备确认。"""
        with self._lock:
            return self._release_failed

    def _latch_new_software_stop_locked(self) -> None:
        self._software_stop_generation += 1
        self._software_estop_latched = True
        self._release_failed = False

    def _mark_release_failed_locked(self, generation: int) -> None:
        # 旧解除与新软件急停交错时，旧回执不能污染新一轮的失败态。
        if self._software_estop_latched and generation == self._software_stop_generation:
            self._release_failed = True

    def _invalidate_release_locked(self) -> None:
        if self._release_pending:
            self._release_failed = True
        self._stop_epoch += 1
        self._release_accepted = False
        if self._release_handoff is not None:
            self._release_handoff.revoke()

    def _send_estop_command(self, enabled: bool) -> bool | None:
        """None 只表示解除在交接前已作废。任何网络等待均在锁外。"""
        payload = {"cmd": {"software_emergency_stop": enabled}}
        if enabled:
            resp = self._client.post_json(self._estop_url, payload)
        else:
            handoff = self._release_handoff
            if handoff is None:
                return None
            resp = self._client.post_guarded(self._estop_url, payload, handoff)
            if resp is None:
                return None
        return resp.ok is True and resp.data.get("state") == COMMON_STATE_SUCCESS

    def trigger_software_estop(self) -> bool:
        """同事件只允许一个在途处置。新风险不等旧回执或解除请求。"""
        with self._lock:
            event = self._software_event
            if event is not None:
                if event in self._stopping_events:
                    return False
                self._stopping_events.add(event)
            self._stop_inflight += 1
            self._invalidate_release_locked()
            self._seq += 1
            self._risk_version += 1
            self._latch_new_software_stop_locked()
        ok = False
        try:
            ok = self._send_estop_command(True) is True
        finally:
            with self._lock:
                self._seq += 1
                self._stop_inflight -= 1
                if event is not None:
                    self._stopping_events.discard(event)
                if event != self._software_event:
                    ok = False
                if ok:
                    self._software_event = None
                    self._monitor_pending = False
                    self._discard_confirmed_locked()
        return ok

    def _hds_clear_locked(self) -> bool:
        """仅信任已完成且无阻断告警的 HDS 快照。调用时须持锁。"""
        return (
            not self._hds_polling and self._hds_gate.owns_latest()
            and self._hds_available is True
            and self._hardware_event is None
            and self._software_event is None
            and not any(is_blocking_alert(alert) for alert in self._cached_alerts)
        )

    def _can_release_locked(self, epoch: int) -> bool:
        ros = self._fresh_ros_frame_locked(self._monotonic())
        # 监控失联也会显示软件急停，但只有实际锁存才允许发起解除。
        return (
            self._software_estop_latched and epoch == self._stop_epoch and not self._stop_inflight
            and not (ros and (ros.wired_emergency_stop or ros.wireless_emergency_stop))
            and self._hds_clear_locked()
        )

    def release_software_estop(self) -> bool:
        """仅本次新指令被受理时返回 True。重复调用不能代替设备状态确认。"""
        with self._lock:
            if self._release_handoff is not None:
                return False
            epoch = self._stop_epoch
            generation = self._software_stop_generation
        try:
            self.get_active_alerts()
        except Exception:
            with self._lock:
                self._mark_release_failed_locked(generation)
            logger.exception("解除前 HDS 复检异常，保持锁定")
            return False

        def commit() -> bool:
            with self._lock:
                return self._can_release_locked(epoch)

        with self._lock:
            # 本轮 HDS 可能刚确认上一次解除。此时不能重发指令并重新锁存。
            if self._release_accepted or self._release_handoff is not None:
                return False
            if not self._can_release_locked(epoch):
                self._mark_release_failed_locked(generation)
                return False
            self._release_handoff = RpcHandoff(commit)
        try:
            try:
                accepted = self._send_estop_command(False)
            except Exception:
                # 传输异常也可能已经送达，沿用拒绝回执的冲突检查和补停路径。
                logger.exception("软件急停解除异常，保持锁定")
                accepted = False
            with self._lock:
                if accepted is None:
                    self._mark_release_failed_locked(generation)
                    return False
                self._seq += 1
                self._software_estop_latched = True
                conflict = not self._can_release_locked(epoch)
                self._invalidate_release_locked()
                self._release_accepted = bool(accepted and not conflict)
                if not self._release_accepted:
                    self._mark_release_failed_locked(generation)
                if conflict:
                    self._stop_inflight += 1
            if conflict:
                # 迟到的 False 可能覆盖 True。补停不确认任何 HDS 事件，也不证明物理停机。
                try:
                    confirmed = self._send_estop_command(True)
                finally:
                    with self._lock:
                        self._stop_inflight -= 1
                logger.error("解除与新风险交错，维持锁定，请人工核验。补停回执=%s", confirmed)
                return False
            if not accepted:
                return False
        finally:
            with self._lock:
                self._release_handoff = None
        logger.info(
            "软件急停解除请求已受理，请等待设备状态确认后再人工恢复。"
            "无有效 ROS 2 状态时需等待新的 HDS 查询，最小查询间隔 %g 秒，恢复时间不固定。",
            self._hds_gate.min_interval_sec,
        )
        return True

    def _ros_receipt(self) -> tuple[int, float]:
        """在解码前取本机代次与收帧时间，解码不占用急停锁。"""
        with self._lock:
            return self._stop_epoch, self._monotonic()

    def _record_ros_edges_locked(self, active: tuple[str, ...], now: float) -> None:
        """完整帧与异常帧共用上升沿处置，持续置位不重复生成事件。"""
        previous = self._fresh_ros_frame_locked(now)
        self._seq += 1
        for field in active:
            if previous and getattr(previous, field):
                continue
            self._invalidate_release_locked()
            self._risk_version += 1
            if field == "software_emergency_stop":
                self._latch_new_software_stop_locked()
            else:
                self._hardware_event = uuid.uuid4().hex

    def _retain_ros_stops_locked(self, active: tuple[str, ...], received: float) -> None:
        """只追加急停，不接收清零位、解除确认、原因或附加告警。"""
        if not active:
            return
        epoch = self._stop_epoch
        self._record_ros_edges_locked(active, self._monotonic())
        if self._stop_epoch == epoch:
            # 不完整帧即使重复置位也不能证明只是持续上报。撤销旧解除，不重复建事件。
            self._invalidate_release_locked()
        for field in active:
            self._ros_stop_only[field] = max(received, self._ros_stop_only.get(field, received))

    def update_ros_emergency_state(
        self, state: EmergencyState, *, _receipt: tuple[int, float] | None = None,
    ) -> None:
        """按通道记录上升沿。正常帧可以更新观测，不能确认尚未处置的硬停。"""
        if not isinstance(state, EmergencyState) or any(
            type(getattr(state, field)) is not bool for field in _REQUIRED_ROS_BOOL_FIELDS
        ):
            raise ValueError("无效 ROS 急停状态")
        with self._lock:
            now = self._monotonic()
            epoch, received = _receipt if _receipt is not None else (self._stop_epoch, now)
            active = tuple(k for k in _REQUIRED_ROS_BOOL_FIELDS if getattr(state, k))
            if (
                epoch != self._stop_epoch or not 0 <= now - received <= self._ros_state_ttl_sec
                or (self._ros_state_updated_at is not None and received < self._ros_state_updated_at)
                or any(received < at for at in self._ros_stop_only.values())
            ):
                # 解码迟到的旧帧不能覆盖更晚到达的急停或证明解除。
                self._retain_ros_stops_locked(active, received)
                return
            self._record_ros_edges_locked(active, now)
            self._ros_stop_only.clear()
            if self._release_pending and not state.is_triggered and self._hds_clear_locked():
                self._software_estop_latched = False
                self._release_failed = False
            self._ros_emergency_state = state.model_copy()
            self._ros_state_updated_at = received

    def update_ros_emergency_payload(
        self, payload: dict[str, Any], *, _receipt: tuple[int, float] | None = None,
    ) -> EmergencyState:
        """严格校验并解析来自 ROS 2 EmergencyStateChannel 的字典载荷。

        缺少必需位或通道类型非法时，先保留字面 True 的急停位，再抛出 ValueError。
        无效帧不能清除已有急停、刷新完整帧或确认解除。
        """
        receipt = _receipt or self._ros_receipt()
        if not isinstance(payload, dict) or not payload:
            raise ValueError("ROS 2 急停载荷为空或格式非法，已拒绝更新")

        data = payload["data"] if isinstance(payload.get("data"), dict) else payload
        data = data.copy()
        try:
            missing = [k for k in _REQUIRED_ROS_BOOL_FIELDS if k not in data]
            if missing:
                raise ValueError(f"ROS 2 急停载荷缺少必需字段 {missing}，已拒绝完整帧")

            channels = {}
            for field_name in (*_REQUIRED_ROS_BOOL_FIELDS, *_ALARM_FIELDS):
                value = data.get(field_name, False)
                if type(value) is not bool:
                    raise ValueError(
                        f"ROS 2 急停字段 {field_name} 必须为 bool，"
                        f"实际为 {type(value).__name__}"
                    )
                channels[field_name] = value

            reason = _as_clean_str(data.get("reason")) or "Reason_UNDEFINED"
            state = _RosEmergencyState(reason=reason, **channels)
        except Exception:
            # 即使原因字段转换或模型构造异常，也先处理独立可辨的急停位，再原样抛出。
            active = tuple(k for k in _REQUIRED_ROS_BOOL_FIELDS if data.get(k) is True)
            with self._lock:
                self._retain_ros_stops_locked(active, receipt[1])
            raise
        self.update_ros_emergency_state(state, _receipt=receipt)
        return state

    def get_emergency_state(self) -> EmergencyState:
        """获取当前综合急停状态（遵循 fail-closed 故障导向安全原则）。

        ROS 2 已触发急停时立即返回。默认策略下，正常帧也要核验 HDS，
        不得用尚未查询、刷新中或失败的快照确认安全。
        """
        with self._lock:
            raw = self._fresh_ros_frame_locked(self._monotonic())
            if raw is not None:
                # 仅显式关闭失联保护时保留原有 ROS 优先行为。
                prefer_ros = (
                    not self._fail_closed_on_hds_error
                    and self._hds_available is not False
                    and self._hardware_event is None
                    and not any(a.alert_code == ESTOP_ALERT_CODE for a in self._cached_alerts)
                )
                if raw.is_triggered or prefer_ros:
                    return self._merge_software_stop_locked(raw)

        self.get_active_alerts()
        with self._lock:
            return self._emergency_locked()

    def _emergency_locked(self) -> EmergencyState:
        raw = self._fresh_ros_frame_locked(self._monotonic())
        if raw is not None and raw.is_triggered:
            return self._merge_software_stop_locked(raw)
        has_estop_alert = self._hardware_event is not None or any(
            a.alert_code == ESTOP_ALERT_CODE for a in self._cached_alerts
        )
        hds_ok = self._monitor_healthy_locked()
        sw_latched = self._software_estop_latched

        unavailable = self._fail_closed_on_hds_error and not hds_ok
        if unavailable or sw_latched or has_estop_alert:
            reason = "Reason_ESTOP_ALERT" if has_estop_alert else "Reason_SOFTWARE_ESTOP"
            # 合并锁存时保留新鲜帧中的附加告警，绝不沿用过期帧。
            state = raw if raw is not None else EmergencyState()
            return state.model_copy(update={
                "reason": REASON_SAFETY_MONITOR_UNAVAILABLE if unavailable else reason,
                "wired_emergency_stop": has_estop_alert,
                "software_emergency_stop": unavailable or sw_latched,
            })
        return raw.model_copy() if raw is not None else EmergencyState()

    def _fresh_ros_frame_locked(self, now: float) -> EmergencyState | None:
        """持锁读取新鲜完整帧，合并仍有效的单向急停观测。"""
        updated_at = self._ros_state_updated_at
        state = self._ros_emergency_state
        if updated_at is None or not 0.0 <= now - updated_at <= self._ros_state_ttl_sec:
            state = None
        stops = {
            field: True for field, received in self._ros_stop_only.items()
            if 0 <= now - received <= self._ros_state_ttl_sec
        }
        if not stops:
            return state
        base = state if state is not None else _RosEmergencyState()
        return base.model_copy(update={**stops, "reason": "Reason_ESTOP_ALERT"})

    def _merge_software_stop_locked(self, state: EmergencyState) -> EmergencyState:
        """只在副本上合并软件急停锁存，保持设备原始帧不变。"""
        if self._software_estop_latched and not state.software_emergency_stop:
            return state.model_copy(
                update={
                    "software_emergency_stop": True,
                    "reason": state.reason
                    if state.reason != "Reason_UNDEFINED"
                    else "Reason_SOFTWARE_ESTOP",
                }
            )
        return state.model_copy()

    def _monitor_healthy_locked(self) -> bool:
        """通信恢复不等于失联事件已经处置。"""
        return (
            self._hds_gate.owns_latest() and not self._hds_polling
            and self._hds_available is True and not self._monitor_pending
        )

    def _visible_alerts_locked(self) -> list[HDSAlert]:
        """合并当前快照和未处置关键告警。向调用者返回副本，避免外部改写。"""
        visible = [a.model_copy() for a in self._cached_alerts]
        live = {(a.alert_code, a.level, a.alert_id) for a in visible}
        visible.extend(a.model_copy() for k, a in self._pending_alerts.items() if k not in live)
        return visible

    def peek_safety_snapshot(self) -> AdapterSnapshot:
        """原子读缓存，不查询设备。序号在同一个适配器实例内可比较。"""
        with self._lock:
            if not self._snapshot_consumer:
                self._snapshot_consumer = True
                self._unacked = {k: (self._seq, a) for k, a in self._pending_alerts.items()}
            pending = {k: alert for k, (_, alert) in self._unacked.items()}
            pending.update(self._pending_alerts)
            return AdapterSnapshot(
                healthy=self._monitor_healthy_locked(),
                emergency_state=self._emergency_locked(),
                active_alerts=[a.model_copy() for a in self._cached_alerts],
                pending_critical_alerts=[a.model_copy() for a in pending.values()],
                snapshot_seq=self._seq, hds_rate_limited=True, risk_version=self._risk_version,
                hw_event_id=self._hardware_event, sw_event_id=self._software_event,
            )

    def get_safety_snapshot(self) -> AdapterSnapshot:
        self.get_active_alerts()
        return self.peek_safety_snapshot()

    def acknowledge_critical_alerts(self, snapshot_seq: int) -> bool:
        """通用 ACK 不代表各通道停妥。硬停另需按事件号确认，H1 另需急停成功。"""
        with self._lock:
            if (
                type(snapshot_seq) is not int or not 1 <= snapshot_seq <= self._seq
                or self._stop_inflight
            ):
                return False
            consumed = [k for k, (seq, _) in self._unacked.items() if seq <= snapshot_seq]
            for key in consumed:
                del self._unacked[key]
            if consumed:
                self._seq += 1
            return True

    def get_active_alerts(self) -> list[HDSAlert]:
        """读取当前与未处置的告警，健康探测和业务检查共用同一个 0.2 Hz 门控。"""
        with self._lock:
            if self._hds_polling or not self._hds_gate.try_acquire():
                return self._visible_alerts_locked()
            self._hds_polling = True
            self._seq += 1
            epoch = self._stop_epoch

        parsed = None
        try:
            resp = self._client.post_json(self._hds_url, {})
            if resp.ok is True and isinstance(resp.data, dict):
                parsed = self._parse_hds_alerts_strict(resp.data)
        finally:
            with self._lock:
                self._hds_polling = False
                self._seq += 1
                self._update_hds_locked(parsed, epoch)
                snapshot = self._visible_alerts_locked()
        return snapshot

    def _retain_risks_locked(self, parsed: list[HDSAlert] | None) -> None:
        """仅在风险新增时换号。一次正常快照后同码重现也必须重新处置。"""
        unavailable = parsed is None or any(a.state == ALERT_STATE_UNDEFINED for a in parsed)
        new_failure = unavailable and self._hds_available is not False
        previous = {
            (a.alert_code, a.level, a.alert_id) for a in self._cached_alerts
            if a.state == ALERT_STATE_ACTIVE
        }
        need_software = False
        new_hardware = False
        for alert in parsed or ():
            if alert.state != ALERT_STATE_ACTIVE or not is_blocking_alert(alert):
                continue
            code = alert.alert_code
            key = (code, alert.level, alert.alert_id)
            if key in previous:
                continue
            if code == ESTOP_ALERT_CODE:
                new_hardware = True
                self._hardware_event = uuid.uuid4().hex
            if alert.level == AlertLevel.H1_FATAL:
                need_software = True
            if (
                key not in self._pending_alerts and len(self._pending_alerts) >= _MAX_PENDING_ALERTS
                or key not in self._unacked and len(self._unacked) >= _MAX_PENDING_ALERTS
            ):
                # 容量不足时保留已有证据并要求主动停机，绝不按正常状态放行。
                new_failure = True
            else:
                self._pending_alerts[key] = alert
                if self._snapshot_consumer:
                    self._unacked[key] = (self._seq, alert)

        if new_failure:
            self._monitor_pending = True
        if need_software or new_failure:
            self._software_event = uuid.uuid4().hex
        if new_failure or any(is_blocking_alert(a) for a in parsed or ()):
            self._invalidate_release_locked()
            if new_failure or need_software or new_hardware:
                self._risk_version += 1

    def _update_hds_locked(self, parsed: list[HDSAlert] | None, epoch: int) -> None:
        """提交同一次查询的告警与解除判定，异常批次不能放行恢复。"""
        self._retain_risks_locked(parsed)
        if parsed is None:
            self._hds_available = False
            return

        unknown = any(a.state == ALERT_STATE_UNDEFINED for a in parsed)
        self._hds_available = not unknown
        if unknown:
            # 仅合并上次可信快照与本次响应，防止连续未知告警按历史 ID 无限累积。
            # 同一条告警优先保留 ACTIVE，首次出现的未知风险也传给编排层。
            alerts = {
                (a.alert_code, a.level, a.alert_id): a for a in self._last_confirmed_alerts
            }
            for alert in parsed:
                key = (alert.alert_code, alert.level, alert.alert_id)
                if alert.state == ALERT_STATE_ACTIVE or key not in alerts:
                    alerts[key] = alert
            self._cached_alerts = list(alerts.values())
        else:
            self._cached_alerts = parsed
            self._last_confirmed_alerts = parsed
            # ROS 缺失或过期时，只允许解除回执之后发起的新 HDS 查询确认恢复。
            if (
                self._release_pending
                and epoch == self._stop_epoch
                and self._fresh_ros_frame_locked(self._monotonic()) is None
                and self._hds_clear_locked()
            ):
                self._software_estop_latched = False
                self._release_failed = False

    def health_check(self) -> bool:
        """与告警读取共用 HDS 门控、校验和缓存，不回退到裸 TCP 探测。"""
        self.get_active_alerts()
        with self._lock:
            return self._monitor_healthy_locked()

    @classmethod
    def _parse_hds_alerts_strict(cls, payload: dict[str, Any]) -> list[HDSAlert] | None:
        """拒绝畸形批次。保留活动告警和状态待确认的关键告警。"""
        data = payload.get("data")
        if not isinstance(data, dict):
            return None
        raw_alerts = data.get("alerts")
        if not isinstance(raw_alerts, list):
            return None

        alerts: list[HDSAlert] = []
        for item in raw_alerts:
            if not isinstance(item, dict):
                return None
            state = item.get("state")
            if state not in _VALID_ALERT_STATES:
                return None
            alert_code = item.get("alert_code")
            if not isinstance(alert_code, str) or not alert_code.strip():
                return None
            try:
                level = AlertLevel(item.get("level"))
            except ValueError:
                return None
            critical = alert_code.strip() == ESTOP_ALERT_CODE or level == AlertLevel.H1_FATAL
            if state != ALERT_STATE_ACTIVE and not (critical and state == ALERT_STATE_UNDEFINED):
                continue

            alert_id = _as_clean_str(item.get("id")) or _as_clean_str(
                item.get("appeared_timestamp")
            )
            description = cls._extract_description(item)

            alerts.append(
                HDSAlert(
                    alert_id=alert_id or "unknown",
                    alert_code=alert_code.strip(),
                    level=level,
                    state=state,
                    description=description,
                )
            )
        return alerts

    @staticmethod
    def _extract_description(item: dict[str, Any]) -> str:
        """优先提取中文告警文案，无中文文案时回退到英文 description。"""
        alert_text = item.get("alert_text")
        if isinstance(alert_text, dict):
            zh = _as_clean_str(alert_text.get("zh_CN"))
            if zh:
                return zh
        return _as_clean_str(item.get("description"))


class Ros2EmergencySubscriber:
    """可选的 ROS 2 Jazzy 急停状态订阅桥接器（延迟导入 rclpy，无 ROS 2 环境安全跳过）。

    严格按 AimDK V3.3 规范配置 QoS：KEEP_LAST(10) + BEST_EFFORT。
    """

    def __init__(
        self,
        safety_adapter: A3USafetyAdapter,
        topic: str = ROS_EMERGENCY_TOPIC,
        decoder: Callable[[Any], dict[str, Any] | None] | None = None,
    ) -> None:
        self._safety = safety_adapter
        self._topic = topic
        self._decoder = decoder
        self._subscription: Any | None = None

    @property
    def topic(self) -> str:
        return self._topic

    def attach_to_node(self, ros_node: Any, msg_type: Any) -> bool:
        """仅在已配置解码器时，将急停订阅挂载到外部创建的 rclpy Node。"""
        if not callable(self._decoder):
            logger.warning("未配置有效的 ROS 2 急停解码器，跳过订阅，保留 HDS 降级模式")
            return False
        try:
            from rclpy.qos import HistoryPolicy, QoSProfile, ReliabilityPolicy
        except ImportError:
            logger.info("当前环境未安装 rclpy，跳过 ROS 2 急停 Topic 订阅（将使用 HDS 降级模式）")
            return False

        qos = QoSProfile(
            history=HistoryPolicy.KEEP_LAST,
            depth=10,
            reliability=ReliabilityPolicy.BEST_EFFORT,
        )
        self._subscription = ros_node.create_subscription(
            msg_type,
            self._topic,
            self._on_message,
            qos,
        )
        return True

    def _on_message(self, msg: Any) -> None:
        if self._decoder is None:
            return
        try:
            receipt = self._safety._ros_receipt()
            decoded = self._decoder(msg)
            if isinstance(decoded, dict):
                self._safety.update_ros_emergency_payload(decoded, _receipt=receipt)
        except Exception as exc:  # noqa: BLE001
            logger.warning("解析 ROS 2 急停消息失败: %s", exc)
