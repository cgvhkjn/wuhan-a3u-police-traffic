"""远征 A3 Ultra 标准动作播放适配器（实现 RobotMotionPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.10.2 节与 7.1 节：
- 动作播放/暂停/复位均通过 MDU:56444 MotionCommandService/SendMotionCommand；
- play_motion 发送后立即返回，不阻塞等待动作执行结束，以保障动作/语音同步 P95 <= 500 ms；
- 通过 MDU:56322 MotionControlActionService/GetAction 校验运控状态，并在真实网络下同步校验 56444 端口。
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig, ApprovedActionUnit
from .offline_speech import HallAudioManifest
from .rpc_client import AimDKRpcClient, CancelScopeMixin, MinIntervalGate, RpcHandoff, RpcResponse

logger = logging.getLogger(__name__)

COMMON_STATE_SUCCESS = "CommonState_SUCCESS"
MOTION_ACTION_NAME = "MotionControlAction_MOTION"
MC_POLL_INTERVAL_SEC = 5.0


class MotionUnconfirmedError(RuntimeError):
    """可能已经送达。#43 将端口异常映射为 motion_unknown，禁止关联播报。"""

    def __init__(self, motion_id: str) -> None:
        self.motion_id = motion_id
        super().__init__(f"动作 {motion_id} 提交未确认，须核对并复位")


def _command_state(reply: RpcResponse) -> str | None:
    if (reply.ok is not True or type(reply.status_code) is not int
            or not 200 <= reply.status_code < 300 or reply.error):
        return None
    return reply.data.get("state")


class MotionApprovalMixin(CancelScopeMixin):
    """仿真和真机在提交前消费素材预检，判明回执后再授权音频。"""

    def __init__(
        self, media_guard: Callable[[str], bool] | None, hall: HallAudioManifest | None,
    ) -> None:
        super().__init__()
        self._media_guard = media_guard
        self._hall = hall

    def matches_action(self, unit: ApprovedActionUnit) -> bool:
        """显式审核表的完整单元核对，供编排在拆分参数前调用。"""
        return self._hall is not None and self._hall.matches_action(unit)

    def _valid_request(self, path: str, ms: int) -> bool:
        if path and type(ms) is int and 0 < ms <= 60000:
            return True
        if self._hall:
            self._hall.record_preflight("")
            self._hall.grant("", "")
        return False

    def _prepare_motion(self, path: str, ms: int, reset: bool) -> object | None:
        generation = self._hall.generation if self._hall else object()
        if self._media_guard and not self._media_guard(path):
            return None
        if self._hall and not self._hall.allows_timing(path, ms, reset):
            return None
        if self._cancelled() or (self._hall and generation is not self._hall.generation):
            return None
        return generation


class A3UMotionAdapter(MotionApprovalMixin):
    """AimDK V3.3 动作控制真机适配器（对应 RobotMotionPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        mc_action_rpc_port: int = 56322,
        require_motion_mode_for_health: bool = False,
        media_guard: Callable[[str], bool] | None = None,
        *, hall: HallAudioManifest | None = None,
        monotonic_fn: Callable[[], float] | None = None,
    ) -> None:
        """初始化动作适配器。

        Args:
            endpoints: 机载三机端点配置，默认使用 AimDKEndpointsConfig 标准地址。
            rpc_client: 同步 HTTP JSON RPC 客户端。
            mc_action_rpc_port: MDU 运控动作状态查询端口（官方默认 56322）。
            require_motion_mode_for_health: 为 True 时，health_check 要求当前处于 MOTION 模式。
        """
        super().__init__(media_guard, hall)
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        self._mc_action_rpc_port = int(mc_action_rpc_port)
        self._require_motion_mode = bool(require_motion_mode_for_health)
        self._last_motion_id: str = ""
        self._lock = threading.Lock()
        self._epoch = 0
        self._resetting = 0
        self._handoff: RpcHandoff | None = None
        self._pending_motion_id = ""

        self._send_motion_url = (
            f"http://{self._endpoints.mdu_ip}:{self._endpoints.motion_rpc_port}"
            "/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"
        )
        self._get_mc_action_url = (
            f"http://{self._endpoints.mdu_ip}:{self._mc_action_rpc_port}"
            "/rpc/aimdk.protocol.MotionControlActionService/GetAction"
        )
        self._monotonic = monotonic_fn or time.monotonic
        self._mc_gate = MinIntervalGate(MC_POLL_INTERVAL_SEC, self._monotonic)
        self._mc_gate.bind(self._client, self._get_mc_action_url, MC_POLL_INTERVAL_SEC)
        self._mc_lock = threading.Lock()
        self._mc_action = ""
        self._mc_started = 0.0

    @property
    def last_motion_id(self) -> str:
        with self._lock:
            return self._last_motion_id

    @property
    def pending_motion_id(self) -> str:
        """未确认目标与已受理目标分开，不能用别的动作复位成功来核销。"""
        with self._lock:
            return self._pending_motion_id

    def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        """明确拒绝或提交前撤销返回 False，送达不明抛 MotionUnconfirmedError。"""
        self._submission_ns.set(None)
        normalized_id = motion_id.strip()
        if not self._valid_request(normalized_id, duration_ms):
            logger.warning("拒绝非法动作请求: motion_id=%r, duration_ms=%r", motion_id, duration_ms)
            return False

        def authorized() -> bool:
            if self._cancelled():
                return False
            with self._lock:
                return epoch == self._epoch and not self._resetting

        handoff = RpcHandoff(authorized, self._cancelled)
        with self._lock:
            if self._pending_motion_id:
                raise MotionUnconfirmedError(self._pending_motion_id)
            if self._resetting or self._handoff is not None:
                return False
            epoch = self._epoch
            self._handoff = handoff
        try:
            generation = self._prepare_motion(normalized_id, duration_ms, auto_reset)
            if generation is None:
                return False
            return self._submit_motion(
                normalized_id, duration_ms, auto_reset, handoff, epoch, generation,
            )
        finally:
            self._submission_ns.set(handoff.submitted_ns)
            with self._lock:
                self._handoff = None

    def _submit_motion(
        self, normalized_id: str, duration_ms: int, auto_reset: bool,
        handoff: RpcHandoff, epoch: int, generation: object,
    ) -> bool:
        payload: dict[str, Any] = {
            "motion_id": normalized_id,
            "duration_ms": int(duration_ms),
            "cmd_end": bool(auto_reset),
            "cmd_pause": False,
            "cmd_reset": False,
            "cmd_repeat": False,
        }
        try:
            resp = self._client.post_guarded(self._send_motion_url, payload, handoff)
            if resp is None:  # 交付前已撤销
                return False
            state = _command_state(resp)
        except Exception as exc:
            self._mark_unknown(normalized_id)
            raise MotionUnconfirmedError(normalized_id) from exc
        # 仅可信回执中的 FAILURE 或兼容拼写 FAILED 表示明确拒绝。
        if state not in (COMMON_STATE_SUCCESS, "CommonState_FAILURE", "CommonState_FAILED"):
            self._mark_unknown(normalized_id)
            raise MotionUnconfirmedError(normalized_id)
        accepted = state == COMMON_STATE_SUCCESS
        cancelled = self._cancelled()
        with self._lock:
            # 迟到成功保留真实回执给编排补停。明确拒绝时沿用现有单播策略。
            if epoch == self._epoch:
                if accepted:
                    self._last_motion_id = normalized_id
                if self._hall and not cancelled:
                    self._hall.grant_motion(normalized_id, generation)
        return accepted

    def _mark_unknown(self, motion_id: str) -> None:
        with self._lock:
            self._pending_motion_id = motion_id
            if self._hall:
                self._hall.set_motion_unknown(True)

    def pause_motion(self, motion_id: str) -> bool:
        """暂停指定（或最近一次）正在播放的动作。"""
        target_id = motion_id.strip() or self.last_motion_id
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
        return _command_state(resp) == COMMON_STATE_SUCCESS

    def reset_motion(self, motion_id: str = "") -> bool:
        """立即中止动作并复位到初始姿态（兼容空 motion_id）。"""
        requested = motion_id.strip()
        with self._lock:
            self._epoch += 1
            self._resetting += 1
            if self._hall:
                self._hall.invalidate()
            if self._handoff is not None:
                self._handoff.revoke()
            pending = self._pending_motion_id
            target_id = requested or pending or self._last_motion_id
        payload: dict[str, Any] = {
            "motion_id": target_id,
            "duration_ms": 0,
            "cmd_end": False,
            "cmd_pause": False,
            "cmd_reset": True,
            "cmd_repeat": False,
        }
        ok = False
        try:
            resp = self._client.post_json(self._send_motion_url, payload)
            ok = _command_state(resp) == COMMON_STATE_SUCCESS
        finally:
            with self._lock:
                self._resetting -= 1
                if ok and target_id == self._last_motion_id:
                    self._last_motion_id = ""
                # 复位开始后才出现的未知结果须重新核清。
                if ok and pending and target_id == pending:
                    self._pending_motion_id = ""
                    if self._hall:
                        self._hall.set_motion_unknown(False)
        return ok

    def get_motion_control_action(self) -> str:
        """巡逻只接受本次实时查询。限频、在途或查询失败一律返回空串。"""
        return self._read_mc_action(allow_cached=False)

    def _read_mc_action(self, *, allow_cached: bool) -> str:
        # 独立锁不阻塞动作复位。其他实例开始刷新后，本实例的旧结果立即失效。
        if not self._mc_lock.acquire(blocking=False):
            return ""
        try:
            if not self._mc_gate.try_acquire():
                age = self._monotonic() - self._mc_started
                if allow_cached and 0 <= age < MC_POLL_INTERVAL_SEC and self._mc_gate.owns_latest():
                    return self._mc_action
                return ""
            self._mc_action = ""
            self._mc_started = self._monotonic()
            resp = self._client.post_json(self._get_mc_action_url, {})
            info = resp.data.get("info") if resp.ok else None
            action = info.get("current_action") if isinstance(info, dict) else None
            age = self._monotonic() - self._mc_started
            if (isinstance(action, str) and 0 <= age < MC_POLL_INTERVAL_SEC
                    and self._mc_gate.owns_latest()):
                self._mc_action = action.strip()
            return self._mc_action
        finally:
            self._mc_lock.release()

    def health_check(self) -> bool:
        """检查 MDU 运控与动作服务（56322 + 56444）连通性，单测 stub 下不穿透裸 TCP。"""
        if self.pending_motion_id:
            return False
        current_action = self._read_mc_action(allow_cached=True)
        if not current_action:
            return False
        if self._require_motion_mode and current_action != MOTION_ACTION_NAME:
            return False
        if not self._client.uses_custom_transport:
            if not self._client.check_tcp_reachable(
                self._endpoints.mdu_ip,
                self._endpoints.motion_rpc_port,
            ):
                return False
        return not self.pending_motion_id
