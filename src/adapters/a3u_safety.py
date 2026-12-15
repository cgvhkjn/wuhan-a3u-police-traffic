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
from typing import Any, Callable

from contracts.models import (
    AimDKEndpointsConfig,
    AlertLevel,
    EmergencyState,
    HDSAlert,
    PollingGuardConfig,
)
from .rpc_client import AimDKRpcClient, MinIntervalGate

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
REASON_SAFETY_MONITOR_UNAVAILABLE = "Reason_SAFETY_MONITOR_UNAVAILABLE"
ROS_EMERGENCY_TOPIC = "/hal_state/emergency/pb_3Aaimdk_2Eprotocol_2EEmergencyStateChannel"
_REQUIRED_ROS_BOOL_FIELDS = (
    "wired_emergency_stop",
    "wireless_emergency_stop",
    "software_emergency_stop",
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


class A3USafetyAdapter:
    """AimDK V3.3 急停与 HDS 健康诊断真机适配器（对应 RobotSafetyPort）。"""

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
        self._lock = threading.Lock()
        self._cached_alerts: list[HDSAlert] = []
        self._last_confirmed_alerts: list[HDSAlert] = []
        self._hds_available: bool | None = None
        self._hds_polling = False
        self._ros_emergency_state: EmergencyState | None = None
        self._ros_state_updated_at: float | None = None
        self._software_estop_latched: bool = False
        self._stop_epoch = 0
        self._release_pending = False

    @property
    def hds_available(self) -> bool | None:
        """最近一次 HDS 健康查询是否成功（None 表示尚未查询）。"""
        with self._lock:
            return self._hds_available

    def trigger_software_estop(self) -> bool:
        """向 ADU 发送主动软件急停指令。"""
        with self._lock:
            # 请求发出前使在途的解除操作失效，不持锁等待网络。
            self._stop_epoch += 1
            self._release_pending = False
        payload = {"cmd": {"software_emergency_stop": True}}
        resp = self._client.post_json(self._estop_url, payload)
        ok = resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS
        if ok:
            with self._lock:
                self._stop_epoch += 1
                self._release_pending = False
                self._software_estop_latched = True
        return ok

    def _hds_clear_locked(self) -> bool:
        """仅信任已完成且无阻断告警的 HDS 快照。调用时须持锁。"""
        return (
            not self._hds_polling
            and self._hds_available is True
            and not any(is_blocking_alert(alert) for alert in self._cached_alerts)
        )

    def release_software_estop(self) -> bool:
        """请求解除软件急停。成功仅表示已受理，须等待设备状态确认后再人工恢复。

        无有效 ROS 2 帧时，依赖受理后发起的 HDS 查询。轮询间隔不代表恢复时限。
        """
        with self._lock:
            epoch = self._stop_epoch
        # 即使 ROS 正常也须核对独立的 HDS 告警。沿用门控，禁止额外高频轮询。
        self.get_active_alerts()
        with self._lock:
            if epoch != self._stop_epoch or not self._hds_clear_locked():
                return False
        payload = {"cmd": {"software_emergency_stop": False}}
        resp = self._client.post_json(self._estop_url, payload)
        if not resp.ok or resp.data.get("state") != COMMON_STATE_SUCCESS:
            return False
        with self._lock:
            if self._stop_epoch != epoch or not self._hds_clear_locked():
                return False
            # 旧 ROS 正常帧及解除前发出的 HDS 查询均不能作为本次解除的证据。
            self._stop_epoch += 1
            ros = self._fresh_ros_state_locked()
            if ros is not None and ros.software_emergency_stop:
                self._software_estop_latched = True
            self._release_pending = self._software_estop_latched
            pending = self._release_pending
        if pending:
            logger.info(
                "软件急停解除请求已受理，请等待设备状态确认后再人工恢复。"
                "无有效 ROS 2 状态时需等待新的 HDS 查询，最小查询间隔 %g 秒，恢复时间不固定。",
                self._hds_gate.min_interval_sec,
            )
        return True

    def update_ros_emergency_state(self, state: EmergencyState) -> None:
        """保存原始上报。通过 ROS 确认解除时，须收到受理回执后的正常帧。"""
        with self._lock:
            now = self._monotonic()
            # 比较原始帧，避免软件锁存或过期上报掩盖新的急停上升沿。
            previous = self._fresh_ros_frame_locked(now)
            if state.software_emergency_stop and (
                previous is None or not previous.software_emergency_stop
            ):
                # 新的软件急停优先于正在等待的解除回执。
                self._stop_epoch += 1
                self._release_pending = False
            elif self._release_pending and not state.is_triggered and self._hds_clear_locked():
                self._software_estop_latched = False
                self._release_pending = False
            self._ros_emergency_state = state.model_copy()
            self._ros_state_updated_at = now

    def update_ros_emergency_payload(self, payload: dict[str, Any]) -> EmergencyState:
        """严格校验并解析来自 ROS 2 EmergencyStateChannel 的字典载荷。

        载荷缺失必需布尔急停字段或类型非法时直接抛出 ValueError，
        绝不以默认值 False 覆盖现有急停状态或清除急停锁存。
        """
        if not isinstance(payload, dict) or not payload:
            raise ValueError("ROS 2 急停载荷为空或格式非法，已拒绝更新")

        data = payload["data"] if isinstance(payload.get("data"), dict) else payload
        missing = [k for k in _REQUIRED_ROS_BOOL_FIELDS if k not in data]
        if missing:
            raise ValueError(f"ROS 2 急停载荷缺少必需字段 {missing}，已拒绝更新")

        for field_name in _REQUIRED_ROS_BOOL_FIELDS:
            if not isinstance(data[field_name], bool):
                raise ValueError(
                    f"ROS 2 急停字段 {field_name} 必须为 bool，"
                    f"实际为 {type(data[field_name]).__name__}"
                )

        reason = _as_clean_str(data.get("reason")) or "Reason_UNDEFINED"
        state = EmergencyState(
            reason=reason,
            wired_emergency_stop=data["wired_emergency_stop"],
            wireless_emergency_stop=data["wireless_emergency_stop"],
            software_emergency_stop=data["software_emergency_stop"],
        )
        self.update_ros_emergency_state(state)
        return state

    def get_emergency_state(self) -> EmergencyState:
        """获取当前综合急停状态（遵循 fail-closed 故障导向安全原则）。

        ROS 2 已触发急停时立即返回。默认策略下，正常帧也要核验 HDS，
        不得用尚未查询、刷新中或失败的快照确认安全。
        """
        with self._lock:
            ros_state = self._fresh_ros_state_locked()
            if ros_state is not None:
                if ros_state.is_triggered:
                    return ros_state
                # 仅显式关闭失联保护时保留原有 ROS 优先行为。
                if (
                    not self._fail_closed_on_hds_error
                    and self._hds_available is not False
                    and not any(a.alert_code == ESTOP_ALERT_CODE for a in self._cached_alerts)
                ):
                    return ros_state

        self.get_active_alerts()
        with self._lock:
            # HDS 请求期间可能收到 ROS 急停。正常 ROS 帧不覆盖本次 HDS 告警或失联。
            ros_state = self._fresh_ros_state_locked()
            if ros_state is not None and ros_state.is_triggered:
                return ros_state
            has_estop_alert = any(a.alert_code == ESTOP_ALERT_CODE for a in self._cached_alerts)
            # H1 致命告警由编排层单独处理，不能误报为设备已经急停。
            hds_ok = not self._hds_polling and self._hds_available is True
            sw_latched = self._software_estop_latched

        if self._fail_closed_on_hds_error and not hds_ok:
            return EmergencyState(
                reason=REASON_SAFETY_MONITOR_UNAVAILABLE,
                wired_emergency_stop=has_estop_alert,
                wireless_emergency_stop=False,
                software_emergency_stop=True,
            )

        if sw_latched or has_estop_alert:
            return EmergencyState(
                reason="Reason_ESTOP_ALERT" if has_estop_alert else "Reason_SOFTWARE_ESTOP",
                wired_emergency_stop=has_estop_alert,
                wireless_emergency_stop=False,
                software_emergency_stop=sw_latched,
            )
        return ros_state if ros_state is not None else EmergencyState()

    def _fresh_ros_frame_locked(self, now: float) -> EmergencyState | None:
        """持锁读取有效期内的原始帧，仅供锁内比较或复制。"""
        updated_at = self._ros_state_updated_at
        if updated_at is None or not 0.0 <= now - updated_at <= self._ros_state_ttl_sec:
            return None
        return self._ros_emergency_state

    def _fresh_ros_state_locked(self) -> EmergencyState | None:
        """读取未过期的 ROS 状态并合并软件急停锁存。调用方需持有 _lock。"""
        state = self._fresh_ros_frame_locked(self._monotonic())
        if state is None:
            return None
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

    def get_active_alerts(self) -> list[HDSAlert]:
        """读取活跃告警并保留待确认的关键告警，查询频率不超过 0.2 Hz。"""
        with self._lock:
            if self._hds_polling or not self._hds_gate.try_acquire():
                return [a.model_copy() for a in self._cached_alerts]
            self._hds_polling = True
            epoch = self._stop_epoch

        parsed = None
        try:
            resp = self._client.post_json(self._hds_url, {})
            if resp.ok:
                parsed = self._parse_hds_alerts_strict(resp.data)
        finally:
            with self._lock:
                self._hds_polling = False
                self._update_hds_locked(parsed, epoch)
                snapshot = [a.model_copy() for a in self._cached_alerts]
        return snapshot

    def _update_hds_locked(self, parsed: list[HDSAlert] | None, epoch: int) -> None:
        """提交同一次查询的告警与解除判定，异常批次不能放行恢复。"""
        if parsed is None:
            self._hds_available = False
            return

        if any(is_blocking_alert(alert) for alert in parsed):
            # 出现新风险后必须重新人工解除，不能靠随后到达的正常帧放行。
            self._stop_epoch += 1
            self._release_pending = False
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
                and self._fresh_ros_state_locked() is None
                and self._hds_clear_locked()
            ):
                self._software_estop_latched = False
                self._release_pending = False

    def health_check(self) -> bool:
        """与告警读取共用 HDS 门控、校验和缓存，不回退到裸 TCP 探测。"""
        self.get_active_alerts()
        with self._lock:
            return not self._hds_polling and self._hds_available is True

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
            decoded = self._decoder(msg)
            if isinstance(decoded, dict):
                self._safety.update_ros_emergency_payload(decoded)
        except Exception as exc:  # noqa: BLE001
            logger.warning("解析 ROS 2 急停消息失败: %s", exc)
