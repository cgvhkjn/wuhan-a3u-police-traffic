"""远征 A3 Ultra 规划导航与任务控制适配器（实现 RobotNavPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.9 节（ADU:53176 PncService）：
- 支持到目标点导航（PlanningNaviToGoal）与到 2D 位姿导航（PlanningNaviToPose2D）；
- 响应返回 64 位整数字符串形式的 task_id，后续状态查询与暂停/恢复/取消接口将纯数字 task_id 转为整数发送；
- ActionGetState 内置 < 1 Hz 频控门控（默认 >= 1.25 s），防止轮询超频。
"""

from __future__ import annotations

import logging
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig, NavTaskState, PollingGuardConfig
from .rpc_client import AimDKRpcClient, MinIntervalGate

logger = logging.getLogger(__name__)

COMMON_STATE_SUCCESS = "CommonState_SUCCESS"


class A3UNavAdapter:
    """AimDK V3.3 规划导航真机适配器（对应 RobotNavPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        polling_guard: PollingGuardConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        monotonic_fn: Callable[[], float] | None = None,
    ) -> None:
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._guard = polling_guard or PollingGuardConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=2.0)

        pnc_base = (
            f"http://{self._endpoints.adu_ip}:{self._endpoints.pnc_rpc_port}"
            "/rpc/aimdk.protocol.PncService"
        )
        self._navi_goal_url = f"{pnc_base}/PlanningNaviToGoal"
        self._navi_pose2d_url = f"{pnc_base}/PlanningNaviToPose2D"
        self._get_state_url = f"{pnc_base}/ActionGetState"
        self._pause_url = f"{pnc_base}/ActionPause"
        self._resume_url = f"{pnc_base}/ActionResume"
        self._cancel_url = f"{pnc_base}/ActionCancel"

        self._state_gate = MinIntervalGate(
            self._guard.nav_poll_interval_sec,
            monotonic_fn=monotonic_fn,
        )
        self._last_task_id: str = ""
        self._cached_states: dict[str, NavTaskState] = {}

    @property
    def last_task_id(self) -> str:
        return self._last_task_id

    def navigate_to_goal(
        self,
        map_id: int,
        target_id: int,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        """下发到点导航任务（task_id=0 由 PNC 自动分配），返回 (accepted, task_id_str)。"""
        payload: dict[str, Any] = {
            "task_id": int(task_id),
            "map_id": int(map_id),
            "target_id": int(target_id),
            "guide_line_id": 0,
            "ackerman_mode": False,
        }
        return self._submit_navigation(self._navi_goal_url, payload, task_id)

    def navigate_to_pose2d(
        self,
        map_id: int,
        x: float,
        y: float,
        angle: float,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        """下发 2D 位姿导航任务（长度单位 m，角度单位 rad），返回 (accepted, task_id_str)。"""
        payload: dict[str, Any] = {
            "task_id": int(task_id),
            "map_id": int(map_id),
            "pose": {
                "position": {"x": float(x), "y": float(y)},
                "angle": float(angle),
            },
            "ackerman_mode": False,
        }
        return self._submit_navigation(self._navi_pose2d_url, payload, task_id)

    def get_task_state(self, task_id: str) -> NavTaskState:
        """查询导航任务状态（内置 < 1 Hz 限流，未到间隔返回缓存值）。"""
        key = str(task_id).strip() or "0"
        if not self._state_gate.try_acquire():
            return self._cached_states.get(key, NavTaskState.UNDEFINED)

        resp = self._client.post_json(
            self._get_state_url,
            {"task_id": self._encode_task_id(key)},
        )
        if not resp.ok:
            return NavTaskState.UNDEFINED

        parsed = self._parse_nav_state(str(resp.data.get("state", "")))
        self._cached_states[key] = parsed
        return parsed

    def pause_task(self, task_id: str) -> bool:
        """暂停指定导航任务。"""
        ok = self._control_task(self._pause_url, task_id)
        if ok:
            self._cached_states[str(task_id).strip()] = NavTaskState.PAUSED
        return ok

    def resume_task(self, task_id: str) -> bool:
        """恢复指定已暂停的导航任务。"""
        ok = self._control_task(self._resume_url, task_id)
        if ok:
            self._cached_states[str(task_id).strip()] = NavTaskState.RUNNING
        return ok

    def cancel_task(self, task_id: str) -> bool:
        """取消指定导航任务（急停或任务中止时优先调用）。"""
        ok = self._control_task(self._cancel_url, task_id)
        if ok:
            key = str(task_id).strip()
            self._cached_states[key] = NavTaskState.IDLE
            if self._last_task_id == key:
                self._last_task_id = ""
        return ok

    def health_check(self) -> bool:
        """通过 ActionGetState(task_id=0) 探测 ADU PNC 服务在线状态。"""
        resp = self._client.post_json(self._get_state_url, {"task_id": 0})
        if not resp.ok:
            return False
        raw_state = str(resp.data.get("state", ""))
        return raw_state.startswith("PncServiceState_")

    def _submit_navigation(
        self,
        url: str,
        payload: dict[str, Any],
        req_task_id: int,
    ) -> tuple[bool, str]:
        resp = self._client.post_json(url, payload)
        if not resp.ok:
            return False, ""

        accepted = resp.data.get("state") == COMMON_STATE_SUCCESS
        if not accepted:
            return False, ""

        returned_id = str(resp.data.get("task_id") or "").strip()
        if not returned_id and req_task_id:
            returned_id = str(req_task_id)
        if returned_id:
            self._last_task_id = returned_id
            self._cached_states[returned_id] = NavTaskState.RUNNING
        return True, returned_id

    def _control_task(self, url: str, task_id: str) -> bool:
        normalized = str(task_id).strip()
        if not normalized:
            return False
        resp = self._client.post_json(url, {"task_id": self._encode_task_id(normalized)})
        return resp.ok and resp.data.get("state") == COMMON_STATE_SUCCESS

    @staticmethod
    def _encode_task_id(task_id: str) -> int | str:
        """将纯数字字符串 task_id 转为整数以对齐 AimDK 官方入参示例。"""
        cleaned = str(task_id).strip()
        if not cleaned:
            return 0
        if cleaned.isdigit():
            return int(cleaned)
        return cleaned

    @staticmethod
    def _parse_nav_state(raw: str) -> NavTaskState:
        for member in NavTaskState:
            if member.value == raw:
                return member
        return NavTaskState.UNDEFINED
