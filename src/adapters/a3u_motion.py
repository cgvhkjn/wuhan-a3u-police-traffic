"""远征 A3 Ultra 标准动作播放适配器（实现 RobotMotionPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.10.2 节与 7.1 节：
- 动作播放/暂停/复位均通过 MDU:56444 MotionCommandService/SendMotionCommand；
- play_motion 发送后立即返回，不阻塞等待动作执行结束，以保障动作/语音同步 P95 <= 500 ms；
- 通过 MDU:56322 MotionControlActionService/GetAction 校验运控状态，并在真实网络下同步校验 56444 端口。
"""

from __future__ import annotations

import logging
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig
from .rpc_client import AimDKRpcClient

logger = logging.getLogger(__name__)

COMMON_STATE_SUCCESS = "CommonState_SUCCESS"
MOTION_ACTION_NAME = "MotionControlAction_MOTION"


class A3UMotionAdapter:
    """AimDK V3.3 动作控制真机适配器（对应 RobotMotionPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        mc_action_rpc_port: int = 56322,
        require_motion_mode_for_health: bool = False,
        media_guard: Callable[[str], bool] | None = None,
    ) -> None:
        """初始化动作适配器。

        Args:
            endpoints: 机载三机端点配置，默认使用 AimDKEndpointsConfig 标准地址。
            rpc_client: 同步 HTTP JSON RPC 客户端。
            mc_action_rpc_port: MDU 运控动作状态查询端口（官方默认 56322）。
            require_motion_mode_for_health: 为 True 时，health_check 要求当前处于 MOTION 模式。
        """
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        self._mc_action_rpc_port = int(mc_action_rpc_port)
        self._require_motion_mode = bool(require_motion_mode_for_health)
        self._last_motion_id: str = ""
        self._media_guard = media_guard

        self._send_motion_url = (
            f"http://{self._endpoints.mdu_ip}:{self._endpoints.motion_rpc_port}"
            "/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"
        )
        self._get_mc_action_url = (
            f"http://{self._endpoints.mdu_ip}:{self._mc_action_rpc_port}"
            "/rpc/aimdk.protocol.MotionControlActionService/GetAction"
        )

    @property
    def last_motion_id(self) -> str:
        return self._last_motion_id

    def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        """触发标准动作播放（非阻塞，下发成功即返回）。"""
        normalized_id = motion_id.strip()
        if not normalized_id or duration_ms <= 0:
            logger.warning("拒绝非法动作请求: motion_id=%r, duration_ms=%r", motion_id, duration_ms)
            return False

        if self._media_guard and not self._media_guard(normalized_id):
            return False
        payload: dict[str, Any] = {
            "motion_id": normalized_id,
            "duration_ms": int(duration_ms),
            "cmd_end": bool(auto_reset),
            "cmd_pause": False,
            "cmd_reset": False,
            "cmd_repeat": False,
        }
        resp = self._client.post_json(self._send_motion_url, payload)
        if not resp.ok:
            return False

        accepted = resp.data.get("state") == COMMON_STATE_SUCCESS
        if accepted:
            self._last_motion_id = normalized_id
        return accepted

    def pause_motion(self, motion_id: str) -> bool:
        """暂停指定（或最近一次）正在播放的动作。"""
        target_id = motion_id.strip() or self._last_motion_id
        if not target_id:
            return False

        payload: dict[str, Any] = {
            "motion_id": target_id,
            "duration_ms": 0,
            "cmd_end": False,
            "cmd_pause": True,
            "cmd_reset": False,
            "cmd_repeat": False,
        }
        resp = self._client.post_json(self._send_motion_url, payload)
        return resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS

    def reset_motion(self, motion_id: str = "") -> bool:
        """立即中止动作并复位到初始姿态（兼容空 motion_id）。"""
        target_id = motion_id.strip() or self._last_motion_id
        payload: dict[str, Any] = {
            "motion_id": target_id,
            "duration_ms": 0,
            "cmd_end": False,
            "cmd_pause": False,
            "cmd_reset": True,
            "cmd_repeat": False,
        }
        resp = self._client.post_json(self._send_motion_url, payload)
        ok = resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS
        if ok:
            self._last_motion_id = ""
        return ok

    def get_motion_control_action(self) -> str:
        """查询当前运控动作模式（如 MotionControlAction_MOTION），失败返回空字符串。"""
        resp = self._client.post_json(self._get_mc_action_url, {})
        if not resp.ok:
            return ""
        info = resp.data.get("info")
        if isinstance(info, dict):
            action = info.get("current_action")
            return action.strip() if isinstance(action, str) else ""
        return ""

    def health_check(self) -> bool:
        """检查 MDU 运控与动作服务（56322 + 56444）连通性，单测 stub 下不穿透裸 TCP。"""
        current_action = self.get_motion_control_action()
        if not current_action:
            return False
        if self._require_motion_mode and current_action != MOTION_ACTION_NAME:
            return False
        if not self._client.uses_custom_transport:
            return self._client.check_tcp_reachable(
                self._endpoints.mdu_ip,
                self._endpoints.motion_rpc_port,
            )
        return True
