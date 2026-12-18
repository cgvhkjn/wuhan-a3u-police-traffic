"""标准动作与语音同步执行器（基于 AimDK V3.3 trace_id 追踪与离线音频降级）。"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Iterator

from contracts.models import ApprovedActionUnit, PollingGuardConfig, TTSStatus
from contracts.ports import RobotAudioPort, RobotMotionPort


@dataclass(frozen=True)
class SyncExecutionReceipt:
    action_id: str
    motion_id: str
    trace_id: str
    audio_mode: str  # "offline_media" | "online_tts" | "unconfirmed" | "cancelled" | "offline_media_unavailable"
    motion_accepted: bool
    audio_accepted: bool
    start_skew_ms: float
    dispatch_delay_ms: float = 0.0
    accepted_monotonic_ms: float | None = None
    clock_backwards: bool = False
    compensation_reset_ok: bool | None = None


class SyncActionAudioExecutor:
    """将审核后的手势动作与语音播报绑定为原子执行单元，支持随时打断与安全限流查询。"""

    def __init__(
        self,
        motion_port: RobotMotionPort,
        audio_port: RobotAudioPort,
        polling_guard: PollingGuardConfig,
        prefer_offline_audio: bool = True,
        monotonic_ms_fn: Callable[[], float] | None = None,
        require_media_ready: bool = False,
    ) -> None:
        self._motion = motion_port
        self._audio = audio_port
        self._guard = polling_guard
        self._prefer_offline = prefer_offline_audio
        self._require_media_ready = bool(require_media_ready)
        self._clock_ms = monotonic_ms_fn or (lambda: time.monotonic() * 1000.0)
        self._lock = threading.RLock()
        self._active_trace_id: str | None = None
        self._active_motion_id: str | None = None
        self._last_audio_poll_ms: float | None = None
        self._last_audio_poll_trace_id: str | None = None
        self._last_audio_status: TTSStatus = TTSStatus.UNKNOWN
        self._last_stop_info: dict[str, bool] | None = {}
        self._cancel_check_var: ContextVar[Callable[[], bool] | None] = ContextVar(
            "sync_executor_cancel_check", default=None
        )

    @contextmanager
    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> Iterator[None]:
        """在当前调用栈绑定抢占取消检查，兼容未透传 is_cancelled 参数的子类覆写。"""
        token = self._cancel_check_var.set(is_cancelled)
        try:
            yield
        finally:
            self._cancel_check_var.reset(token)

    def _effective_cancel_fn(
        self, is_cancelled: Callable[[], bool] | None
    ) -> Callable[[], bool] | None:
        return is_cancelled if is_cancelled is not None else self._cancel_check_var.get()

    def _effective_cancel(self, is_cancelled: Callable[[], bool] | None) -> bool:
        fn = self._effective_cancel_fn(is_cancelled)
        return bool(fn()) if fn is not None else False

    @contextmanager
    def _audio_cancel_scope(
        self, is_cancelled: Callable[[], bool] | None
    ) -> Iterator[None]:
        """若音频端口实现了可选 AudioCancelScopePort，将编排取消判定透传至其提交临界区（P0-05）。"""
        fn = self._effective_cancel_fn(is_cancelled)
        scope_fn = getattr(self._audio, "cancel_scope", None)
        if fn is not None and callable(scope_fn):
            with scope_fn(fn):
                yield
            return
        yield

    def _cancelled_after_motion(
        self, unit: ApprovedActionUnit, motion_ok: bool
    ) -> SyncExecutionReceipt:
        """动作受理后、音频发出前被抢占：立即复位动作并绝不发起新播报。"""
        comp_ok: bool | None = None
        if motion_ok:
            comp_ok = self._compensate_reset_motion(unit.motion_id)
            if not comp_ok:
                with self._lock:
                    self._active_motion_id = unit.motion_id
        return SyncExecutionReceipt(
            action_id=unit.action_id,
            motion_id=unit.motion_id,
            trace_id="",
            audio_mode="cancelled",
            motion_accepted=motion_ok,
            audio_accepted=False,
            start_skew_ms=0.0,
            compensation_reset_ok=comp_ok,
        )

    def _check_offline_media_ready(self, file_name: str) -> bool:
        """P0-07 / P2-05：核验离线音频就绪。

        - 若音频端口显式声明了 `media_ready` 属性，必须可调用且返回字面布尔 True（不可调用、None 或异常绝不静默跳过）；
        - 若 `require_media_ready=True`（hardware 离线/首选离线），缺失 `media_ready` 同样必须拒绝。
        """
        has_attr = hasattr(self._audio, "media_ready")
        media_ready_fn = getattr(self._audio, "media_ready", None) if has_attr else None
        if not has_attr:
            return not self._require_media_ready
        if not callable(media_ready_fn):
            return False
        try:
            return media_ready_fn(file_name) is True
        except Exception:
            return False

    def _compensate_reset_motion(self, motion_id: str) -> bool:
        try:
            return self._motion.reset_motion(motion_id) is True
        except Exception:
            return False

    @property
    def active_trace_id(self) -> str | None:
        with self._lock:
            return self._active_trace_id

    @property
    def active_motion_id(self) -> str | None:
        with self._lock:
            return self._active_motion_id

    @property
    def last_stop_info(self) -> dict[str, bool] | None:
        with self._lock:
            return dict(self._last_stop_info) if self._last_stop_info is not None else None

    @last_stop_info.setter
    def last_stop_info(self, value: dict[str, bool] | None) -> None:
        with self._lock:
            self._last_stop_info = dict(value) if value is not None else None

    def execute_unit(
        self,
        unit: ApprovedActionUnit,
        network_online: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> SyncExecutionReceipt:
        """同步触发动作与播报，离线或无网时自动选择 PlayMediaFile，避免 PlayTTS 失败。

        - 若提供 `is_cancelled`，在动作调用前后及音频回退前核对抢占状态，急停后绝不再发新播放请求；
        - 若在线 TTS 失败回退离线媒体，按实际受理通道发起时刻计算 start_skew_ms（S03）。
        """
        req_trace = f"{unit.action_id}_{uuid.uuid4().hex[:8]}"

        if self._effective_cancel(is_cancelled):
            return SyncExecutionReceipt(
                action_id=unit.action_id,
                motion_id=unit.motion_id,
                trace_id="",
                audio_mode="cancelled",
                motion_accepted=False,
                audio_accepted=False,
                start_skew_ms=0.0,
            )

        use_online_tts = (not self._prefer_offline) and network_online
        if not use_online_tts:
            # P0-07 / P2-05 / #33：离线同步动作派发前实时预检必需素材，缺失/不可调用/异常/超时一律不发动作与播放。
            if not self._check_offline_media_ready(unit.offline_audio_file):
                return SyncExecutionReceipt(
                    action_id=unit.action_id,
                    motion_id=unit.motion_id,
                    trace_id="",
                    audio_mode="offline_media_unavailable",
                    motion_accepted=False,
                    audio_accepted=False,
                    start_skew_ms=0.0,
                )
            if self._effective_cancel(is_cancelled):
                return SyncExecutionReceipt(
                    action_id=unit.action_id,
                    motion_id=unit.motion_id,
                    trace_id="",
                    audio_mode="cancelled",
                    motion_accepted=False,
                    audio_accepted=False,
                    start_skew_ms=0.0,
                )

        mono_start = time.monotonic() * 1000.0
        t_motion = self._clock_ms()
        motion_ok = self._motion.play_motion(
            motion_id=unit.motion_id,
            duration_ms=unit.duration_ms,
            auto_reset=True,
        )

        if self._effective_cancel(is_cancelled):
            return self._cancelled_after_motion(unit, motion_ok)

        audio_mode = "offline_media"
        t_audio = self._clock_ms()
        # P0-05：读取音频发起时间或线程调度切换期间若发生急停/停止/接管，紧邻音频调用前立刻拦截
        if self._effective_cancel(is_cancelled):
            return self._cancelled_after_motion(unit, motion_ok)

        if use_online_tts:
            try:
                with self._audio_cancel_scope(is_cancelled):
                    raw_ok, raw_trace = self._audio.play_tts(unit.tts_text, req_trace)
            except Exception:
                # 播报超时/网络异常属于结果未知，禁止降级重发离线音频
                audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
            else:
                clean_trace = raw_trace.strip() if isinstance(raw_trace, str) else ""
                if raw_ok is True and clean_trace:
                    audio_ok, actual_trace, audio_mode = True, clean_trace, "online_tts"
                elif raw_ok is not True and clean_trace.upper() == "CANCELLED":
                    return self._cancelled_after_motion(unit, motion_ok)
                elif (raw_ok is True and not clean_trace) or (
                    raw_ok is not True and clean_trace.upper() == "UNCONFIRMED"
                ):
                    # 受理缺号或适配层标记未确认：禁止自动重发离线文件
                    audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
                else:
                    if self._effective_cancel(is_cancelled):
                        return self._cancelled_after_motion(unit, motion_ok)
                    # P0-05 / P2-05：回退离线媒体前核验素材就绪并再次检查失效信号
                    if not self._check_offline_media_ready(unit.offline_audio_file):
                        audio_ok, actual_trace, audio_mode = False, "", "offline_media_unavailable"
                    elif self._effective_cancel(is_cancelled):
                        return self._cancelled_after_motion(unit, motion_ok)
                    else:
                        # 仅在在线 TTS 明确拒绝时回退离线音频文件，并按实际受理通道发起时刻重新计时（S03）
                        t_audio = self._clock_ms()
                        if self._effective_cancel(is_cancelled):
                            return self._cancelled_after_motion(unit, motion_ok)
                        try:
                            with self._audio_cancel_scope(is_cancelled):
                                fb_ok, fb_trace = self._audio.play_media_file(
                                    unit.offline_audio_file, req_trace
                                )
                        except Exception:
                            audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
                        else:
                            fb_clean = fb_trace.strip() if isinstance(fb_trace, str) else ""
                            if fb_ok is True and fb_clean:
                                audio_ok, actual_trace, audio_mode = True, fb_clean, "offline_media"
                            elif fb_ok is not True and fb_clean.upper() == "CANCELLED":
                                return self._cancelled_after_motion(unit, motion_ok)
                            elif (fb_ok is True and not fb_clean) or (
                                fb_ok is not True and fb_clean.upper() == "UNCONFIRMED"
                            ):
                                audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
                            else:
                                audio_ok, actual_trace, audio_mode = False, fb_clean, "offline_media"
        else:
            try:
                with self._audio_cancel_scope(is_cancelled):
                    raw_ok, raw_trace = self._audio.play_media_file(
                        unit.offline_audio_file, req_trace
                    )
            except Exception:
                audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
            else:
                clean_trace = raw_trace.strip() if isinstance(raw_trace, str) else ""
                if raw_ok is True and clean_trace:
                    audio_ok, actual_trace, audio_mode = True, clean_trace, "offline_media"
                elif raw_ok is not True and clean_trace.upper() == "CANCELLED":
                    return self._cancelled_after_motion(unit, motion_ok)
                elif (raw_ok is True and not clean_trace) or (
                    raw_ok is not True and clean_trace.upper() == "UNCONFIRMED"
                ):
                    audio_ok, actual_trace, audio_mode = False, "", "unconfirmed"
                else:
                    audio_ok, actual_trace, audio_mode = False, clean_trace, "offline_media"

        mono_done = time.monotonic() * 1000.0
        clock_delta = t_audio - t_motion
        clock_backwards = clock_delta < 0.0
        mono_delay = max(0.0, mono_done - mono_start)
        dispatch_delay_ms = max(mono_delay, max(0.0, clock_delta))
        skew_ms = abs(clock_delta)

        # P1-05：动作已受理但音频失败（明确拒绝或未确认）时执行动作补偿复位，禁止重发音频
        compensation_reset_ok: bool | None = None
        if motion_ok and (not audio_ok) and (not self._effective_cancel(is_cancelled)):
            compensation_reset_ok = self._compensate_reset_motion(unit.motion_id)

        with self._lock:
            # P1-03 / P0-04：仅当新动作/新语音实际受理时更新活跃追踪 ID；若补偿复位成功则不再保留无效动作追踪
            if motion_ok and compensation_reset_ok is not True:
                self._active_motion_id = unit.motion_id
            if audio_ok:
                self._active_trace_id = actual_trace
                self._last_audio_poll_trace_id = None
                self._last_audio_status = TTSStatus.IN_QUE
            elif self._active_trace_id is None:
                self._last_audio_poll_trace_id = None
                self._last_audio_status = TTSStatus.ERROR

        return SyncExecutionReceipt(
            action_id=unit.action_id,
            motion_id=unit.motion_id,
            trace_id=actual_trace,
            audio_mode=audio_mode,
            motion_accepted=motion_ok,
            audio_accepted=audio_ok,
            start_skew_ms=round(skew_ms, 2),
            dispatch_delay_ms=round(dispatch_delay_ms, 2),
            accepted_monotonic_ms=mono_done,
            clock_backwards=clock_backwards,
            compensation_reset_ok=compensation_reset_ok,
        )

    def speak_only(
        self,
        text: str,
        offline_file: str = "",
        network_online: bool = False,
        trace_prefix: str = "speech",
        is_cancelled: Callable[[], bool] | None = None,
    ) -> tuple[bool, str, str]:
        """纯语音播报（如大厅问答/叫号），遵循无网降级、抢占拦截与受理不明禁重发规则（P1-06）。"""
        if self._effective_cancel(is_cancelled):
            return False, "", "cancelled"
        req_trace = f"{trace_prefix}_{uuid.uuid4().hex[:8]}"

        def _settle_audio_result(ok: bool, actual_trace: str, mode_name: str) -> tuple[bool, str, str]:
            clean_trace = actual_trace.strip() if isinstance(actual_trace, str) else ""
            if ok is True:
                if not clean_trace:
                    # P1-06：底层回报受理但缺 trace，属于受理不明，禁止重发并交上层按 UNCONFIRMED 结算
                    return False, "", "unconfirmed"
                with self._lock:
                    self._active_trace_id = clean_trace
                    self._last_audio_poll_trace_id = None
                    self._last_audio_status = TTSStatus.IN_QUE
                return True, clean_trace, mode_name
            if clean_trace.upper() == "CANCELLED":
                return False, "", "cancelled"
            if clean_trace.upper() == "UNCONFIRMED":
                return False, "", "unconfirmed"
            with self._lock:
                if self._active_trace_id is None:
                    self._last_audio_poll_trace_id = None
                    self._last_audio_status = TTSStatus.ERROR
            return False, clean_trace, mode_name

        text_bytes = len(text.encode("utf-8"))
        if (not self._prefer_offline) and network_online and text_bytes <= 1024:
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            try:
                with self._audio_cancel_scope(is_cancelled):
                    ok, actual_trace = self._audio.play_tts(text, req_trace)
            except Exception:
                # 播报超时/异常属于结果未知，绝不降级重发
                return False, "", "unconfirmed"
            settled_ok, settled_trace, settled_mode = _settle_audio_result(ok, actual_trace, "online_tts")
            if settled_ok or settled_mode in ("unconfirmed", "cancelled"):
                return settled_ok, settled_trace, settled_mode
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            # 无离线音频文件可降级时，绝不再二次重发 play_tts，防止同一次叫号重复请求（P1-06）
            if not offline_file:
                return False, settled_trace, "online_tts"

        if offline_file:
            if not self._check_offline_media_ready(offline_file):
                return False, "", "offline_media_unavailable"
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            try:
                with self._audio_cancel_scope(is_cancelled):
                    ok, actual_trace = self._audio.play_media_file(offline_file, req_trace)
            except Exception:
                return False, "", "unconfirmed"
            return _settle_audio_result(ok, actual_trace, "offline_media")

        # 统一按 AimDK PlayTTS 1024 字节 UTF-8 上限校验：超长不静默截断，不超长则完整送播（消除 200 字硬截断）
        if text_bytes > 1024:
            return False, "", "text_too_long"

        if self._effective_cancel(is_cancelled):
            return False, "", "cancelled"

        # 无离线文件且非首选在线时仅尝试单次 TTS（由适配层决定本地合成或拒绝）
        try:
            with self._audio_cancel_scope(is_cancelled):
                ok, actual_trace = self._audio.play_tts(text, req_trace)
        except Exception:
            return False, "", "unconfirmed"
        return _settle_audio_result(ok, actual_trace, "online_tts_fallback")

    def poll_audio_status(self, now_ms: float | None = None) -> TTSStatus:
        """遵守 AimDK < 1 Hz 安全限流查询当前播报状态，并按 trace_id 隔离缓存避免串读旧任务。"""
        with self._lock:
            trace_id = self._active_trace_id
            if not trace_id:
                return TTSStatus.NOT_IN_QUE
            ts = now_ms if now_ms is not None else self._clock_ms()
            min_gap_ms = self._guard.audio_poll_interval_sec * 1000.0
            if self._last_audio_poll_ms is not None and (ts - self._last_audio_poll_ms) < min_gap_ms:
                if self._last_audio_poll_trace_id == trace_id:
                    return self._last_audio_status
                # 新启动的播报处于全局限流冷却期内：返回新任务初始态，绝不返回旧任务的 NOT_IN_QUE/END
                return TTSStatus.IN_QUE
            self._last_audio_poll_ms = ts

        try:
            status = self._audio.get_audio_status(trace_id)
        except Exception:
            return TTSStatus.UNKNOWN

        with self._lock:
            if self._active_trace_id != trace_id:
                # 查询在途时已切换/停止任务，拒绝过期旧回包覆盖新任务状态
                return self._last_audio_status if self._active_trace_id else TTSStatus.STOP
            self._last_audio_poll_trace_id = trace_id
            self._last_audio_status = status
            if status in (TTSStatus.END, TTSStatus.STOP, TTSStatus.NOT_IN_QUE, TTSStatus.ERROR):
                self._active_trace_id = None
        return status

    def stop_immediately(
        self,
        *,
        extra_trace_id: str = "",
        extra_motion_id: str = "",
    ) -> dict[str, bool]:
        """立即打断当前语音并复位动作；支持迟到补停显式指定 trace_id/motion_id，严格仅承认布尔 True 回执。"""
        with self._lock:
            active_trace = self._active_trace_id
            active_motion = self._active_motion_id or ""

        traces_to_stop: list[str] = []
        for tid in (active_trace, extra_trace_id.strip()):
            if tid and tid not in traces_to_stop:
                traces_to_stop.append(tid)

        tts_stopped = True
        for tid in traces_to_stop:
            try:
                if self._audio.stop_tts(tid) is not True:
                    tts_stopped = False
            except Exception:
                tts_stopped = False

        try:
            hal_stopped = self._audio.stop_hal_audio() is True
        except Exception:
            hal_stopped = False

        motions_to_reset: list[str] = []
        if active_motion:
            motions_to_reset.append(active_motion)
        cleaned_extra_motion = extra_motion_id.strip()
        if cleaned_extra_motion and cleaned_extra_motion not in motions_to_reset:
            motions_to_reset.append(cleaned_extra_motion)
        if not motions_to_reset:
            motions_to_reset.append("")

        motion_reset = True
        for mid in motions_to_reset:
            try:
                if self._motion.reset_motion(mid) is not True:
                    motion_reset = False
            except Exception:
                motion_reset = False

        info = {
            "tts_stopped": tts_stopped,
            "hal_audio_stopped": hal_stopped,
            "motion_reset": motion_reset,
        }
        with self._lock:
            if tts_stopped and self._active_trace_id in traces_to_stop:
                self._active_trace_id = None
                self._last_audio_poll_trace_id = None
                self._last_audio_status = TTSStatus.STOP
            if motion_reset and (self._active_motion_id or "") in motions_to_reset:
                self._active_motion_id = None
            self._last_stop_info = dict(info)
        return info
