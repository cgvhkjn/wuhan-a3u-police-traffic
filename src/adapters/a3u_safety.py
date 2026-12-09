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
        self._hds_available: bool | None = None
        self._ros_emergency_state: EmergencyState | None = None
        self._ros_state_updated_at: float | None = None
        self._software_estop_latched: bool = False

    @property
    def hds_available(self) -> bool | None:
        """最近一次 HDS 健康查询是否成功（None 表示尚未查询）。"""
        with self._lock:
            return self._hds_available

    def trigger_software_estop(self) -> bool:
        """向 ADU 发送主动软件急停指令。"""
        payload = {"cmd": {"software_emergency_stop": True}}
        resp = self._client.post_json(self._estop_url, payload)
        ok = resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS
        if ok:
            with self._lock:
                self._software_estop_latched = True
        return ok

    def release_software_estop(self) -> bool:
        """在现场人工确认安全后，向 ADU 下发解除软件急停指令并清除本地锁存。"""
        payload = {"cmd": {"software_emergency_stop": False}}
        resp = self._client.post_json(self._estop_url, payload)
        ok = resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS
        if ok:
            with self._lock:
                self._software_estop_latched = False
                if self._ros_emergency_state is not None:
                    self._ros_emergency_state = self._ros_emergency_state.model_copy(
                        update={"software_emergency_stop": False}
                    )
        return ok

    def update_ros_emergency_state(self, state: EmergencyState) -> None:
        """由外部 ROS 2 订阅回调线程安全地注入最新急停状态并记录接收时间。

        安全约束：不因 ROS 帧中 software_emergency_stop=False 而自动清除本地软件急停锁存，
        避免旧缓存帧在竞态窗口内覆盖刚下发的软件急停；锁存仅通过 release_software_estop() 解除。
        """
        with self._lock:
            self._ros_emergency_state = state
            self._ros_state_updated_at = self._monotonic()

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

        优先使用未过期的 ROS 2 状态。没有新鲜状态时查询 HDS，
        查询完成后再次检查 ROS 2 急停和软件急停锁存。
        """
        with self._lock:
            ros_state = self._fresh_ros_state_locked()
            if ros_state is not None:
                return ros_state

        self.get_active_alerts()
        with self._lock:
            # HDS 请求期间可能收到 ROS 急停。正常 ROS 帧不覆盖本次 HDS 告警或失联。
            ros_state = self._fresh_ros_state_locked()
            if ros_state is not None and ros_state.is_triggered:
                return ros_state
            has_estop_alert = any(a.alert_code == ESTOP_ALERT_CODE for a in self._cached_alerts)
            hds_ok = self._hds_available
            sw_latched = self._software_estop_latched

        if self._fail_closed_on_hds_error and hds_ok is not True:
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
        return EmergencyState()

    def _fresh_ros_state_locked(self) -> EmergencyState | None:
        """读取未过期的 ROS 状态并合并软件急停锁存。调用方需持有 _lock。"""
        state = self._ros_emergency_state
        updated_at = self._ros_state_updated_at
        if state is None or updated_at is None:
            return None
        if not 0.0 <= self._monotonic() - updated_at <= self._ros_state_ttl_sec:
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
        return state

    def get_active_alerts(self) -> list[HDSAlert]:
        """获取 MDU 当前活跃告警列表（严格受 <= 0.2 Hz 频控保护）。"""
        if not self._hds_gate.try_acquire():
            with self._lock:
                return list(self._cached_alerts)

        resp = self._client.post_json(self._hds_url, {})
        parsed = self._parse_hds_alerts_strict(resp.data) if resp.ok else None
        if parsed is None:
            # 通信失败或响应结构异常时标记 HDS 不可用，并保守保留最近缓存告警
            with self._lock:
                self._hds_available = False
                return list(self._cached_alerts)

        with self._lock:
            self._hds_available = True
            self._cached_alerts = parsed
        return list(parsed)

    def health_check(self) -> bool:
        """检查 HDS 服务是否健康（冷却期内直接复用 _hds_available，严禁回退裸 TCP 探测）。"""
        if self._hds_gate.try_acquire():
            resp = self._client.post_json(self._hds_url, {})
            parsed = self._parse_hds_alerts_strict(resp.data) if resp.ok else None
            if parsed is not None:
                with self._lock:
                    self._hds_available = True
                    self._cached_alerts = parsed
                return True
            with self._lock:
                self._hds_available = False
            return False

        with self._lock:
            return self._hds_available is True

    @classmethod
    def _parse_hds_alerts_strict(cls, payload: dict[str, Any]) -> list[HDSAlert] | None:
        """校验整批告警。任一条目格式不合法时返回 None，调用方保留上次告警。"""
        data = payload.get("data")
        if not isinstance(data, dict):
            return None
        raw_alerts = data.get("alerts")
        if not isinstance(raw_alerts, list):
            return None

        active: list[HDSAlert] = []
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
            if state != ALERT_STATE_ACTIVE:
                continue

            alert_id = _as_clean_str(item.get("id")) or _as_clean_str(
                item.get("appeared_timestamp")
            )
            description = cls._extract_description(item)

            active.append(
                HDSAlert(
                    alert_id=alert_id or "unknown",
                    alert_code=alert_code.strip(),
                    level=level,
                    state=state,
                    description=description,
                )
            )
        return active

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
        """将急停订阅挂载到外部已创建的 rclpy Node 上。"""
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
