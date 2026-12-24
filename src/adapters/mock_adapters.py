"""无真机本地仿真适配器实现（供 simulation 模式联调、演示与压测使用）。

完整实现 RobotMotionPort / RobotAudioPort / RobotNavPort / RobotSafetyPort 四个硬件契约，
并尽量还原 AimDK V3.3 真实行为语义（如 PlayTTS 1024B 限制与随机后缀、离线音频回传原 ID、
PNC 64 位整数字符串 task_id、HDS 活跃告警与急停复位逻辑）。
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from contracts.models import AlertLevel, EmergencyState, HDSAlert, NavTaskState, TTSStatus

from .a3u_audio import PlaybackScopeMixin
from .a3u_motion import MotionApprovalMixin
from .a3u_safety import is_blocking_alert
from .offline_speech import HallAudioManifest, valid_media_name

MAX_TTS_UTF8_BYTES = 1024


@dataclass(frozen=True)
class SimMotionRecord:
    """仿真动作执行记录。"""

    motion_id: str
    duration_ms: int
    auto_reset: bool


class SimMotionAdapter(MotionApprovalMixin):
    """本地仿真动作适配器（实现 RobotMotionPort）。"""

    def __init__(
        self, healthy: bool = True, media_guard: Callable[[str], bool] | None = None,
        *, hall: HallAudioManifest | None = None,
    ) -> None:
        super().__init__(media_guard, hall)
        self.healthy = healthy
        self._epoch = 0
        self._lock = threading.Lock()
        self.active_motion_id: str | None = None
        self.paused: bool = False
        self.played_history: list[SimMotionRecord] = []
        self.reset_history: list[str] = []

    def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
        if not self.healthy or not self._valid_request(motion_id.strip(), duration_ms):
            return False
        with self._lock:
            epoch = self._epoch
        generation = self._prepare_motion(motion_id.strip(), duration_ms, auto_reset)
        if generation is None:
            return False
        with self._lock:
            if epoch != self._epoch:
                return False
            self.active_motion_id = motion_id.strip()
            if self._hall:
                self._hall.grant_motion(self.active_motion_id, generation)
            self.paused = False
            self.played_history.append(
                SimMotionRecord(
                    motion_id=self.active_motion_id,
                    duration_ms=int(duration_ms),
                    auto_reset=bool(auto_reset),
                )
            )
        return True

    def pause_motion(self, motion_id: str) -> bool:
        if not self.healthy:
            return False
        with self._lock:
            target = motion_id.strip() or (self.active_motion_id or "")
            if not target:
                return False
            self.paused = True
        return True

    def reset_motion(self, motion_id: str = "") -> bool:
        with self._lock:
            self._epoch += 1
            if self._hall:
                self._hall.invalidate()
            if not self.healthy:
                return False
            target = motion_id.strip() or (self.active_motion_id or "")
            self.reset_history.append(target)
            self.active_motion_id = None
            self.paused = False
        return True

    def health_check(self) -> bool:
        return self.healthy


class SimAudioAdapter(PlaybackScopeMixin):
    """本地仿真语音适配器（实现 RobotAudioPort）。"""

    def __init__(
        self,
        healthy: bool = True,
        tts_online: bool = False,
        *,
        media_ready: Callable[[str], bool] | None = None,
        hall: HallAudioManifest | None = None,
    ) -> None:
        super().__init__()
        self._media_ready = media_ready
        self._hall = hall
        self.healthy = healthy
        self._tts_online = tts_online
        self._lock = threading.Lock()
        self._statuses: dict[str, TTSStatus] = {}
        self.tts_history: list[tuple[str, str, str]] = []
        self.media_history: list[tuple[str, str, str]] = []
        self.stopped_traces: list[str] = []
        self.hal_stop_count: int = 0
        self._play_epoch = 0
        self._preflight = threading.local()

    @PlaybackScopeMixin.tts_online.setter
    def tts_online(self, enabled: bool) -> None:
        """仿真压测允许运行中切换，真机只读。"""
        self._tts_online = enabled

    def play_tts(
        self,
        text: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        epoch = self._play_ticket()
        if epoch is None or self._cancelled():
            return self._not_sent("UNCONFIRMED")
        cleaned = text.strip()
        if not (self.healthy and self.tts_online) or not cleaned:
            return False, trace_id
        if len(cleaned.encode("utf-8")) > MAX_TTS_UTF8_BYTES:
            return False, trace_id

        actual_trace = f"{trace_id}_simtts_{uuid.uuid4().hex[:6]}"
        if self._cancelled():
            return self._not_sent("UNCONFIRMED")
        with self._lock:
            if epoch != self._play_epoch:
                return self._not_sent("UNCONFIRMED")
            self.tts_history.append((cleaned, actual_trace, domain))
            self._statuses[actual_trace] = TTSStatus.PLAYING
        return True, actual_trace

    def action_media_ready(self, action_id: str, file_name: str) -> bool:
        """同步动作预检。仅把本站审核过的动作和文件组合交给本次播放。"""
        if self._hall is None:
            return False
        self._hall.record_preflight("")
        self._hall.grant("", "")
        if self._hall.actions.get(action_id) != file_name or not self.media_ready(file_name):
            return False
        return bool(self._hall.grant(file_name, f"action:{action_id}"))

    def media_ready(self, file_name: str) -> bool:
        """动作前保存同一同步调用链的预检结果，最终核验不产生新授权。"""
        epoch = self._play_ticket()
        self._preflight.ticket = None
        if epoch is None:
            return False
        ready = self._check_media(file_name)
        # 预检可能早于播放入口。停止后返回的旧结果不能获得新代次。
        with self._lock:
            ready = ready and epoch == self._play_epoch
            if ready:
                self._preflight.ticket = (file_name, epoch)
            if self._hall:
                self._hall.record_preflight(file_name if ready else "")
                if not ready:
                    self._hall.revoke(file_name)
        return ready

    def _check_media(self, file_name: str) -> bool:
        """模拟动作前预检，注入素材服务时使用实际核验结果。"""
        if not self.healthy or not valid_media_name(file_name):
            return False
        if self._hall and not self._hall.purpose(file_name):
            return False
        try:
            return self._media_ready is None or self._media_ready(file_name) is True
        except Exception:
            return False

    def play_media_file(
        self,
        file_name: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        """模拟 PlayMediaFile 原样返回有效的播报 ID。"""
        cleaned = file_name.strip()
        actual_trace = trace_id.strip()
        if not self.healthy or not cleaned or not actual_trace:
            return False, trace_id

        epoch = self._play_ticket()
        if epoch is None or self._cancelled():
            return self._not_sent(trace_id)
        ticket = getattr(self._preflight, "ticket", None)
        self._preflight.ticket = None
        if ticket and ticket[0] == cleaned and ticket[1] != epoch:
            return False, trace_id
        if not self._check_media(cleaned):
            if self._hall:
                self._hall.revoke(cleaned)
            return False, trace_id
        if self._cancelled():
            return self._not_sent(trace_id)
        with self._lock:
            if epoch != self._play_epoch:
                return self._not_sent(trace_id)
            if self._hall and not self._hall.authorize_play(cleaned, actual_trace):
                return False, trace_id
            self.media_history.append((cleaned, actual_trace, domain))
            self._statuses[actual_trace] = TTSStatus.PLAYING
        return True, actual_trace

    def get_audio_status(self, trace_id: str) -> TTSStatus:
        with self._lock:
            return self._statuses.get(trace_id, TTSStatus.NOT_IN_QUE)

    def mark_finished(self, trace_id: str) -> None:
        """仿真辅助方法：将指定播报标记为已结束移出队列。"""
        with self._lock:
            if trace_id in self._statuses:
                self._statuses[trace_id] = TTSStatus.NOT_IN_QUE

    def stop_tts(self, trace_id: str) -> bool:
        with self._lock:
            self._play_epoch += 1
            if self._hall:
                self._hall.invalidate()
            if not self.healthy:
                return False
            self.stopped_traces.append(trace_id)
            if trace_id in self._statuses:
                self._statuses[trace_id] = TTSStatus.STOP
        return True

    def stop_hal_audio(self) -> bool:
        with self._lock:
            self._play_epoch += 1
            if self._hall:
                self._hall.invalidate()
            if not self.healthy:
                return False
            self.hal_stop_count += 1
            for trace, status in self._statuses.items():
                if status in (TTSStatus.BEGIN, TTSStatus.IN_QUE, TTSStatus.PLAYING):
                    self._statuses[trace] = TTSStatus.STOP
        return True

    def health_check(self) -> bool:
        return self.healthy


class SimNavAdapter:
    """本地仿真规划导航适配器（实现 RobotNavPort）。"""

    def __init__(self, healthy: bool = True, initial_task_seq: int = 9820900000000000000) -> None:
        self.healthy = healthy
        self._lock = threading.Lock()
        self._seq = initial_task_seq
        self.tasks: dict[str, NavTaskState] = {}
        self.goal_history: list[tuple[int, int, str]] = []
        self.pose_history: list[tuple[int, float, float, float, str]] = []
        self.cancelled_tasks: list[str] = []

    def navigate_to_goal(
        self,
        map_id: int,
        target_id: int,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        if not self.healthy:
            return False, ""
        with self._lock:
            tid = self._allocate_task_id(task_id)
            self.tasks[tid] = NavTaskState.RUNNING
            self.goal_history.append((int(map_id), int(target_id), tid))
        return True, tid

    def navigate_to_pose2d(
        self,
        map_id: int,
        x: float,
        y: float,
        angle: float,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        if not self.healthy:
            return False, ""
        with self._lock:
            tid = self._allocate_task_id(task_id)
            self.tasks[tid] = NavTaskState.RUNNING
            self.pose_history.append((int(map_id), float(x), float(y), float(angle), tid))
        return True, tid

    def get_task_state(self, task_id: str) -> NavTaskState:
        with self._lock:
            if not task_id.strip() or task_id.strip() == "0":
                if not self.tasks:
                    return NavTaskState.IDLE
                return list(self.tasks.values())[-1]
            return self.tasks.get(task_id.strip(), NavTaskState.FAILED)

    def pause_task(self, task_id: str) -> bool:
        with self._lock:
            key = task_id.strip()
            if key not in self.tasks:
                return False
            self.tasks[key] = NavTaskState.PAUSED
            return True

    def resume_task(self, task_id: str) -> bool:
        with self._lock:
            key = task_id.strip()
            if key not in self.tasks:
                return False
            self.tasks[key] = NavTaskState.RUNNING
            return True

    def cancel_task(self, task_id: str) -> bool:
        with self._lock:
            key = task_id.strip()
            if key not in self.tasks:
                return False
            self.tasks[key] = NavTaskState.IDLE
            self.cancelled_tasks.append(key)
            return True

    def mark_task_state(self, task_id: str, state: NavTaskState) -> None:
        """仿真辅助方法：显式推进导航任务到 SUCCESS / FAILED 等状态。"""
        with self._lock:
            self.tasks[task_id.strip()] = state

    def health_check(self) -> bool:
        return self.healthy

    def _allocate_task_id(self, requested: int) -> str:
        if requested > 0:
            return str(int(requested))
        self._seq += 1
        return str(self._seq)


class SimSafetyAdapter:
    """本地仿真安全与急停适配器（实现 RobotSafetyPort）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._emergency = EmergencyState()
        self._alerts: list[HDSAlert] = []
        self.software_estop_count: int = 0

    def trigger_software_estop(self) -> bool:
        with self._lock:
            self.software_estop_count += 1
            self._emergency = self._emergency.model_copy(
                update={
                    "reason": "Reason_SOFTWARE_ESTOP",
                    "software_emergency_stop": True,
                }
            )
        return True

    def get_emergency_state(self) -> EmergencyState:
        with self._lock:
            return self._emergency.model_copy()

    def get_active_alerts(self) -> list[HDSAlert]:
        with self._lock:
            return [
                a.model_copy()
                for a in self._alerts
                if a.state == "AlertState_ACTIVE" or is_blocking_alert(a)
            ]

    def inject_hardware_estop(self, wireless: bool = False) -> None:
        """仿真辅助方法：注入有线/无线急停拍下及对应 A2000003 告警。"""
        with self._lock:
            self._emergency = EmergencyState(
                reason="Reason_WIRELESS_ESTOP" if wireless else "Reason_WIRED_ESTOP",
                wired_emergency_stop=not wireless,
                wireless_emergency_stop=wireless,
                software_emergency_stop=self._emergency.software_emergency_stop,
            )
            if not any(a.alert_code == "A2000003" for a in self._alerts):
                self._alerts.append(
                    HDSAlert(
                        alert_id="sim_estop_001",
                        alert_code="A2000003",
                        level=AlertLevel.H5_STATUS,
                        state="AlertState_ACTIVE",
                        description="急停拍下",
                    )
                )

    def inject_alert(self, alert: HDSAlert) -> None:
        """仿真辅助方法：注入一条自定义 HDS 告警。"""
        with self._lock:
            self._alerts.append(alert)

    def reset_all_estop_and_alerts(self) -> None:
        """仿真辅助方法：模拟现场物理急停旋钮复位与告警清除。"""
        with self._lock:
            self._emergency = EmergencyState()
            self._alerts.clear()
