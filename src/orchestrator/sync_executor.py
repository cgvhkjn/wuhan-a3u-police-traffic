"""标准动作与语音同步执行器（基于 AimDK V3.3 trace_id 追踪与离线音频降级）。"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable

from contracts.models import ApprovedActionUnit, PollingGuardConfig, TTSStatus
from contracts.ports import RobotAudioPort, RobotMotionPort


@dataclass(frozen=True)
class SyncExecutionReceipt:
    action_id: str
    motion_id: str
    trace_id: str
    audio_mode: str  # "offline_media" | "online_tts"
    motion_accepted: bool
    audio_accepted: bool
    start_skew_ms: float


class SyncActionAudioExecutor:
    """将审核后的手势动作与语音播报绑定为原子执行单元，支持随时打断与安全限流查询。"""

    def __init__(
        self,
        motion_port: RobotMotionPort,
        audio_port: RobotAudioPort,
        polling_guard: PollingGuardConfig,
        prefer_offline_audio: bool = True,
        monotonic_ms_fn: Callable[[], float] | None = None,
    ) -> None:
        self._motion = motion_port
        self._audio = audio_port
        self._guard = polling_guard
        self._prefer_offline = prefer_offline_audio
        self._clock_ms = monotonic_ms_fn or (lambda: time.monotonic() * 1000.0)
        self._lock = threading.RLock()
        self._active_trace_id: str | None = None
        self._active_motion_id: str | None = None
        self._last_audio_poll_ms: float | None = None
        self._last_audio_status: TTSStatus = TTSStatus.UNKNOWN

    @property
    def active_trace_id(self) -> str | None:
        with self._lock:
            return self._active_trace_id

    @property
    def active_motion_id(self) -> str | None:
        with self._lock:
            return self._active_motion_id

    def execute_unit(
        self, unit: ApprovedActionUnit, network_online: bool = False
    ) -> SyncExecutionReceipt:
        """同步触发动作与播报，离线或无网时自动选择 PlayMediaFile，避免 PlayTTS 失败。"""
        req_trace = f"{unit.action_id}_{uuid.uuid4().hex[:8]}"

        t_motion = self._clock_ms()
        motion_ok = self._motion.play_motion(
            motion_id=unit.motion_id,
            duration_ms=unit.duration_ms,
            auto_reset=True,
        )

        use_online_tts = (not self._prefer_offline) and network_online
        audio_mode = "offline_media"
        t_audio = self._clock_ms()
        if use_online_tts:
            audio_ok, actual_trace = self._audio.play_tts(unit.tts_text, req_trace)
            if audio_ok:
                audio_mode = "online_tts"
            else:
                # 在线 TTS 异常时自动回退离线音频文件
                audio_ok, actual_trace = self._audio.play_media_file(
                    unit.offline_audio_file, req_trace
                )
        else:
            audio_ok, actual_trace = self._audio.play_media_file(
                unit.offline_audio_file, req_trace
            )

        skew_ms = abs(t_audio - t_motion)
        with self._lock:
            self._active_motion_id = unit.motion_id if motion_ok else None
            self._active_trace_id = actual_trace if audio_ok else None
            self._last_audio_status = TTSStatus.IN_QUE if audio_ok else TTSStatus.ERROR

        return SyncExecutionReceipt(
            action_id=unit.action_id,
            motion_id=unit.motion_id,
            trace_id=actual_trace,
            audio_mode=audio_mode,
            motion_accepted=motion_ok,
            audio_accepted=audio_ok,
            start_skew_ms=round(skew_ms, 2),
        )

    def speak_only(
        self,
        text: str,
        offline_file: str = "",
        network_online: bool = False,
        trace_prefix: str = "speech",
    ) -> tuple[bool, str, str]:
        """纯语音播报（如大厅问答/叫号），同样遵循无网降级规则。"""
        req_trace = f"{trace_prefix}_{uuid.uuid4().hex[:8]}"
        if (not self._prefer_offline) and network_online and len(text.encode("utf-8")) <= 1024:
            ok, actual_trace = self._audio.play_tts(text, req_trace)
            if ok:
                with self._lock:
                    self._active_trace_id = actual_trace
                return True, actual_trace, "online_tts"
        if offline_file:
            ok, actual_trace = self._audio.play_media_file(offline_file, req_trace)
            with self._lock:
                self._active_trace_id = actual_trace if ok else None
            return ok, actual_trace, "offline_media"
        # 无离线文件且非首选在线时仍尝试 TTS（由适配层决定本地合成或回退）
        ok, actual_trace = self._audio.play_tts(text[:200], req_trace)
        with self._lock:
            self._active_trace_id = actual_trace if ok else None
        return ok, actual_trace, "online_tts_fallback"

    def poll_audio_status(self, now_ms: float | None = None) -> TTSStatus:
        """遵守 AimDK < 1 Hz 安全限流查询当前播报状态，未到间隔返回缓存值。"""
        with self._lock:
            trace_id = self._active_trace_id
            if not trace_id:
                return TTSStatus.NOT_IN_QUE
            ts = now_ms if now_ms is not None else self._clock_ms()
            min_gap_ms = self._guard.audio_poll_interval_sec * 1000.0
            if self._last_audio_poll_ms is not None and (ts - self._last_audio_poll_ms) < min_gap_ms:
                return self._last_audio_status
            self._last_audio_poll_ms = ts

        status = self._audio.get_audio_status(trace_id)
        with self._lock:
            self._last_audio_status = status
            if status in (TTSStatus.END, TTSStatus.STOP, TTSStatus.NOT_IN_QUE, TTSStatus.ERROR):
                if self._active_trace_id == trace_id:
                    self._active_trace_id = None
        return status

    def stop_immediately(self) -> dict[str, bool]:
        """立即打断当前语音并复位动作（支持手动停止、冲突中止与急停）。"""
        with self._lock:
            trace_id = self._active_trace_id
            motion_id = self._active_motion_id or ""
            self._active_trace_id = None
            self._active_motion_id = None
            self._last_audio_status = TTSStatus.STOP
        tts_stopped = True
        if trace_id:
            tts_stopped = self._audio.stop_tts(trace_id)
        hal_stopped = self._audio.stop_hal_audio()
        motion_reset = self._motion.reset_motion(motion_id)
        return {
            "tts_stopped": tts_stopped,
            "hal_audio_stopped": hal_stopped,
            "motion_reset": motion_reset,
        }
