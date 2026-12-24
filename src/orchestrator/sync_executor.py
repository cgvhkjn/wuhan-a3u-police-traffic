"""标准动作与语音同步执行器（基于 AimDK V3.3 trace_id 追踪与离线音频降级）。"""

from __future__ import annotations

from collections.abc import Iterable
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
    motion_unknown: bool = False
    audio_unknown: bool = False


class SyncActionAudioExecutor:
    """将审核后的手势动作与语音播报绑定为原子执行单元，支持随时打断、取消透传与按目标停机核销。"""

    def __init__(
        self,
        motion_port: RobotMotionPort,
        audio_port: RobotAudioPort,
        polling_guard: PollingGuardConfig,
        prefer_offline_audio: bool = True,
        monotonic_ms_fn: Callable[[], float] | None = None,
        require_media_ready: bool = False,
        admission_guard: Callable[[], None] | None = None,
        allow_online_tts: bool | None = None,
    ) -> None:
        self._motion = motion_port
        self._audio = audio_port
        self._guard = polling_guard
        self._prefer_offline = prefer_offline_audio
        self._require_media_ready = bool(require_media_ready)
        self._admission_guard = admission_guard
        self._allow_online_tts = allow_online_tts
        self._clock_ms = monotonic_ms_fn or (lambda: time.monotonic() * 1000.0)
        self._lock = threading.RLock()
        self._active_trace_id: str | None = None
        self._active_motion_id: str | None = None
        self._last_audio_poll_ms: float | None = None
        self._last_audio_poll_trace_id: str | None = None
        self._last_audio_status: TTSStatus = TTSStatus.UNKNOWN
        self._last_stop_info: dict[str, bool] | None = {}
        self._last_stop_targets: dict[str, list[str]] = {
            "tts_succeeded": [],
            "tts_failed": [],
            "motion_succeeded": [],
            "motion_failed": [],
        }
        self._last_stop_motion_mode: str = "none"
        self._cancel_check_var: ContextVar[Callable[[], bool] | None] = ContextVar(
            "sync_executor_cancel_check", default=None
        )
        self._orchestrator_owned_var: ContextVar[bool] = ContextVar(
            "sync_executor_orchestrator_owned", default=False
        )

    @contextmanager
    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> Iterator[None]:
        """在当前调用栈绑定抢占取消检查，兼容未透传 is_cancelled 参数的子类覆写。"""
        token = self._cancel_check_var.set(is_cancelled)
        try:
            yield
        finally:
            self._cancel_check_var.reset(token)

    @contextmanager
    def _orchestrator_dispatch_scope(self) -> Iterator[None]:
        """标识本次调用来自编排层受控业务入口（用于区隔直接旁路调用与编排内部调用）。"""
        token = self._orchestrator_owned_var.set(True)
        try:
            yield
        finally:
            self._orchestrator_owned_var.reset(token)

    def _assert_admission(self) -> None:
        """P0-R09：阻止自检前、硬件未就绪、主管停摆或停机锁定时绕过编排直调执行器。"""
        if self._admission_guard is not None:
            self._admission_guard()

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
        """P0-R08：若音频端口实现 AudioCancelScopePort，将编排取消判定透传至其预检与提交临界区。"""
        fn = self._effective_cancel_fn(is_cancelled)
        scope_fn = getattr(self._audio, "cancel_scope", None)
        if fn is not None and callable(scope_fn):
            with scope_fn(fn):
                yield
            return
        yield

    @contextmanager
    def _motion_cancel_scope(
        self, is_cancelled: Callable[[], bool] | None
    ) -> Iterator[None]:
        """A01：若动作端口实现 MotionCancelScopePort，将编排取消判定透传至动作提交临界区。"""
        fn = self._effective_cancel_fn(is_cancelled)
        scope_fn = getattr(self._motion, "cancel_scope", None)
        if fn is not None and callable(scope_fn):
            with scope_fn(fn):
                yield
            return
        yield

    def _check_motion_matches_action(
        self,
        unit: ApprovedActionUnit,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> bool:
        """C09：当动作端口绑定了显式审核清单（或独立实现 MotionActionMatchPort）时，在派发前校验动作-音频整单元一致。"""
        match_fn = getattr(self._motion, "matches_action", None)
        if not callable(match_fn):
            return True
        explicit_flag = getattr(self._motion, "has_explicit_action_manifest", None)
        if explicit_flag is False:
            return True
        if explicit_flag is not True and hasattr(self._motion, "_hall"):
            hall = getattr(self._motion, "_hall", None)
            if hall is None or getattr(hall, "_motions", None) is None:
                return True
        try:
            with self._motion_cancel_scope(is_cancelled):
                return match_fn(unit) is True
        except Exception:
            return False

    def _cancelled_after_motion(
        self, unit: ApprovedActionUnit, motion_ok: bool
    ) -> SyncExecutionReceipt:
        """动作受理后、音频发出前被抢占：立即复位动作并绝不发起新播报，不污染新任务活跃字段。"""
        comp_ok: bool | None = None
        if motion_ok:
            comp_ok = self._compensate_reset_motion(unit.motion_id)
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

    def _check_offline_media_ready(
        self, file_name: str, is_cancelled: Callable[[], bool] | None = None
    ) -> bool:
        """P0-07 / P0-R09 / P2-05：严格核验离线音频就绪（仅字面布尔 True 放行，异常/1/不可调用一律拒绝）。"""
        has_attr = hasattr(self._audio, "media_ready")
        media_ready_fn = getattr(self._audio, "media_ready", None) if has_attr else None
        if not has_attr:
            return not self._require_media_ready
        if not callable(media_ready_fn):
            return False
        try:
            with self._audio_cancel_scope(is_cancelled):
                return media_ready_fn(file_name) is True
        except Exception:
            return False

    def _compensate_reset_motion(self, motion_id: str) -> bool:
        try:
            return self._motion.reset_motion(motion_id) is True
        except Exception:
            return False

    def _can_use_online_tts(self, network_online: bool) -> bool:
        """P1-R10：判定是否允许在线 TTS（支持动态开关回调）；强制离线绝不回退在线。"""
        if callable(self._allow_online_tts):
            try:
                if self._allow_online_tts() is False:
                    return False
            except Exception:
                return False
        elif self._allow_online_tts is False:
            return False
        return bool(network_online)

    def _forbid_offline_to_online_fallback(self, network_online: bool) -> bool:
        """P1-R10：判定当前是否处于强制离线路由（hardware 离线 / 显式禁用在线 / 音频端口禁止在线 / require_media_ready）。"""
        if self._allow_online_tts is False:
            return True
        if callable(self._allow_online_tts):
            try:
                if self._allow_online_tts() is False:
                    return True
            except Exception:
                return True
        if self._require_media_ready and not network_online:
            return True
        # C11：优先读取公开只读属性 tts_online，兼容旧实现私有 _tts_online
        tts_online = getattr(self._audio, "tts_online", None)
        if tts_online is None:
            tts_online = getattr(self._audio, "_tts_online", None)
        if tts_online is False:
            return True
        if getattr(self._audio, "_require_offline_media", None) is True and not network_online:
            return True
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

    @property
    def last_stop_targets(self) -> dict[str, list[str]]:
        with self._lock:
            return {k: list(v) for k, v in self._last_stop_targets.items()}

    @property
    def last_stop_motion_mode(self) -> str:
        """最近一次 stop_immediately 动作复位模式：targeted（已知目标）/ conservative_empty（无活动动作保守复位）/ none。"""
        with self._lock:
            return self._last_stop_motion_mode

    def execute_unit(
        self,
        unit: ApprovedActionUnit,
        network_online: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
        *,
        pre_dispatch_check: Callable[[], bool] | None = None,
        local_validity_check: Callable[[], bool] | None = None,
        recheck_signal_predicate: Callable[[float], bool] | None = None,
        is_preempted: Callable[[], bool] | None = None,
    ) -> SyncExecutionReceipt:
        """同步触发动作与播报（A01/A02、C09/C11、P0-R07/08/09、P1-R09/10/12）。"""
        self._assert_admission()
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

        use_online_tts = (not self._prefer_offline) and self._can_use_online_tts(network_online)
        ran_external_media_check = False
        media_check_elapsed_ms = 0.0
        if not use_online_tts:
            ran_external_media_check = hasattr(self._audio, "media_ready")
            t_media_start = time.monotonic() * 1000.0
            media_ok = self._check_offline_media_ready(unit.offline_audio_file, is_cancelled)
            media_check_elapsed_ms = max(0.0, time.monotonic() * 1000.0 - t_media_start)
            if not media_ok:
                return SyncExecutionReceipt(
                    action_id=unit.action_id,
                    motion_id=unit.motion_id,
                    trace_id="",
                    audio_mode="offline_media_unavailable",
                    motion_accepted=False,
                    audio_accepted=False,
                    start_skew_ms=0.0,
                )
            if self._effective_cancel(is_cancelled) or (
                local_validity_check is not None and local_validity_check() is not True
            ):
                return SyncExecutionReceipt(
                    action_id=unit.action_id,
                    motion_id=unit.motion_id,
                    trace_id="",
                    audio_mode="cancelled",
                    motion_accepted=False,
                    audio_accepted=False,
                    start_skew_ms=0.0,
                )

        # C09：动作派发前校验动作-音频映射匹配，不匹配直接拒发（动作与音频 RPC 均为 0）
        if not self._check_motion_matches_action(unit, is_cancelled):
            return SyncExecutionReceipt(
                action_id=unit.action_id,
                motion_id=unit.motion_id,
                trace_id="",
                audio_mode="motion_action_mismatch",
                motion_accepted=False,
                audio_accepted=False,
                start_skew_ms=0.0,
            )

        # P0-R09 / C11 / P1-R12：先执行零 I/O 准入、取消与本地时钟有效性校验；
        # 仅当外部媒体预检确实发生显著阻塞或时钟前进（或调用方显式要求）时才重读外部信号灯。
        self._assert_admission()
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
        if local_validity_check is not None and local_validity_check() is not True:
            return SyncExecutionReceipt(
                action_id=unit.action_id,
                motion_id=unit.motion_id,
                trace_id="",
                audio_mode="cancelled",
                motion_accepted=False,
                audio_accepted=False,
                start_skew_ms=0.0,
            )
        should_recheck_signal = (
            ran_external_media_check
            and pre_dispatch_check is not None
            and (
                recheck_signal_predicate is None
                or recheck_signal_predicate(media_check_elapsed_ms) is True
            )
        )
        if should_recheck_signal and pre_dispatch_check is not None and pre_dispatch_check() is not True:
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

        # A01 / A02 / P1-R09：透传动作取消域并严格三态判定回执（区分明确拒绝、提交前取消、未知）
        motion_ok = False
        motion_unknown = False
        motion_cancelled = False
        try:
            with self._motion_cancel_scope(is_cancelled):
                raw_motion = self._motion.play_motion(
                    motion_id=unit.motion_id,
                    duration_ms=unit.duration_ms,
                    auto_reset=True,
                )
            if raw_motion is True:
                motion_ok = True
            elif raw_motion is False:
                motion_ok = False
            elif isinstance(raw_motion, tuple) and len(raw_motion) == 2:
                m_ok, m_tag = raw_motion
                tag_upper = m_tag.strip().upper() if isinstance(m_tag, str) else ""
                if m_ok is False and tag_upper == "CANCELLED":
                    motion_cancelled = True
                elif m_ok is False and tag_upper == "UNCONFIRMED":
                    motion_unknown = True
                elif m_ok is True and tag_upper not in ("UNCONFIRMED", "CANCELLED"):
                    motion_ok = True
                elif m_ok is False:
                    motion_ok = False
                else:
                    motion_unknown = True
            else:
                motion_unknown = True
        except Exception:
            motion_unknown = True

        if motion_cancelled:
            return SyncExecutionReceipt(
                action_id=unit.action_id,
                motion_id=unit.motion_id,
                trace_id="",
                audio_mode="cancelled",
                motion_accepted=False,
                audio_accepted=False,
                start_skew_ms=0.0,
            )

        if motion_unknown:
            return SyncExecutionReceipt(
                action_id=unit.action_id,
                motion_id=unit.motion_id,
                trace_id="",
                audio_mode="unconfirmed",
                motion_accepted=False,
                audio_accepted=False,
                start_skew_ms=0.0,
                motion_unknown=True,
            )

        # C11：动作与语音同步窗口内禁止额外外部拉灯，仅执行零 I/O 取消及本地时钟有效期校验
        if self._effective_cancel(is_cancelled) or (
            local_validity_check is not None and local_validity_check() is not True
        ):
            return self._cancelled_after_motion(unit, motion_ok)

        audio_mode = "offline_media"
        t_audio = self._clock_ms()
        if self._effective_cancel(is_cancelled):
            return self._cancelled_after_motion(unit, motion_ok)

        audio_unknown = False
        if use_online_tts:
            try:
                with self._audio_cancel_scope(is_cancelled):
                    raw_ok, raw_trace = self._audio.play_tts(unit.tts_text, req_trace)
            except Exception:
                audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
            else:
                clean_trace = raw_trace.strip() if isinstance(raw_trace, str) else ""
                if raw_ok is True and clean_trace and clean_trace.upper() not in ("UNCONFIRMED", "CANCELLED"):
                    audio_ok, actual_trace, audio_mode = True, clean_trace, "online_tts"
                elif raw_ok is False and clean_trace.upper() == "CANCELLED":
                    return self._cancelled_after_motion(unit, motion_ok)
                elif (
                    (raw_ok is not True and raw_ok is not False)
                    or (raw_ok is True and (not clean_trace or clean_trace.upper() in ("UNCONFIRMED", "CANCELLED")))
                    or (raw_ok is False and clean_trace.upper() == "UNCONFIRMED")
                ):
                    audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
                else:
                    if self._effective_cancel(is_cancelled):
                        return self._cancelled_after_motion(unit, motion_ok)
                    if not self._check_offline_media_ready(unit.offline_audio_file, is_cancelled):
                        audio_ok, actual_trace, audio_mode = False, "", "offline_media_unavailable"
                    elif self._effective_cancel(is_cancelled) or (
                        local_validity_check is not None and local_validity_check() is not True
                    ):
                        return self._cancelled_after_motion(unit, motion_ok)
                    else:
                        t_audio = self._clock_ms()
                        if self._effective_cancel(is_cancelled) or (
                            local_validity_check is not None and local_validity_check() is not True
                        ):
                            return self._cancelled_after_motion(unit, motion_ok)
                        try:
                            with self._audio_cancel_scope(is_cancelled):
                                fb_ok, fb_trace = self._audio.play_media_file(
                                    unit.offline_audio_file, req_trace
                                )
                        except Exception:
                            audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
                        else:
                            fb_clean = fb_trace.strip() if isinstance(fb_trace, str) else ""
                            if fb_ok is True and fb_clean and fb_clean.upper() not in ("UNCONFIRMED", "CANCELLED"):
                                audio_ok, actual_trace, audio_mode = True, fb_clean, "offline_media"
                            elif fb_ok is False and fb_clean.upper() == "CANCELLED":
                                return self._cancelled_after_motion(unit, motion_ok)
                            elif (
                                (fb_ok is not True and fb_ok is not False)
                                or (fb_ok is True and (not fb_clean or fb_clean.upper() in ("UNCONFIRMED", "CANCELLED")))
                                or (fb_ok is False and fb_clean.upper() == "UNCONFIRMED")
                            ):
                                audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
                            else:
                                audio_ok, actual_trace, audio_mode = False, fb_clean, "offline_media"
        else:
            try:
                with self._audio_cancel_scope(is_cancelled):
                    raw_ok, raw_trace = self._audio.play_media_file(
                        unit.offline_audio_file, req_trace
                    )
            except Exception:
                audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
            else:
                clean_trace = raw_trace.strip() if isinstance(raw_trace, str) else ""
                if raw_ok is True and clean_trace and clean_trace.upper() not in ("UNCONFIRMED", "CANCELLED"):
                    audio_ok, actual_trace, audio_mode = True, clean_trace, "offline_media"
                elif raw_ok is False and clean_trace.upper() == "CANCELLED":
                    return self._cancelled_after_motion(unit, motion_ok)
                elif (
                    (raw_ok is not True and raw_ok is not False)
                    or (raw_ok is True and (not clean_trace or clean_trace.upper() in ("UNCONFIRMED", "CANCELLED")))
                    or (raw_ok is False and clean_trace.upper() == "UNCONFIRMED")
                ):
                    audio_ok, actual_trace, audio_mode, audio_unknown = False, "", "unconfirmed", True
                else:
                    audio_ok, actual_trace, audio_mode = False, clean_trace, "offline_media"

        mono_done = time.monotonic() * 1000.0
        clock_delta = t_audio - t_motion
        clock_backwards = clock_delta < 0.0
        mono_delay = max(0.0, mono_done - mono_start)
        dispatch_delay_ms = max(mono_delay, max(0.0, clock_delta))
        skew_ms = abs(clock_delta)
        # A05：当适配器暴露真实进入传输层的单调纳秒时间戳时，优先按传输提交间隔计算同步偏差，反映端口内部等待
        if motion_ok and audio_ok:
            motion_sub_ns = getattr(self._motion, "last_submission_ns", None)
            audio_sub_ns = getattr(self._audio, "last_submission_ns", None)
            if type(motion_sub_ns) is int and type(audio_sub_ns) is int:
                skew_ms = abs(audio_sub_ns - motion_sub_ns) / 1_000_000.0

        # P1-05 / P1-R09 / C11 V2.5：区分「外部急停/接管抢占」与「仅灯态失效」；
        # 仅当真正被外部抢占时交由上层 _handle_preempted_late_stop 统一补停；若未被抢占但动作已受理且音频失败/未知，仍须立即补偿复位动作
        compensation_reset_ok: bool | None = None
        if is_preempted is not None:
            try:
                preempted_now = is_preempted() is True
            except Exception:
                preempted_now = True
        else:
            preempted_now = self._effective_cancel(is_cancelled)
        if motion_ok and (not audio_ok) and (not preempted_now):
            compensation_reset_ok = self._compensate_reset_motion(unit.motion_id)

        # P0-R07：若执行期间已被抢占取消，绝不污染当前活跃 _active_motion_id / _active_trace_id
        if not preempted_now:
            with self._lock:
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
            motion_unknown=False,
            audio_unknown=audio_unknown,
        )

    def speak_only(
        self,
        text: str,
        offline_file: str = "",
        network_online: bool = False,
        trace_prefix: str = "speech",
        is_cancelled: Callable[[], bool] | None = None,
    ) -> tuple[bool, str, str]:
        """纯语音播报（大厅问答/叫号）：严格门禁、离线禁在线回退（P1-R10）、取消透传与防迟到污染（P0-R07）。"""
        self._assert_admission()
        if self._effective_cancel(is_cancelled):
            return False, "", "cancelled"
        req_trace = f"{trace_prefix}_{uuid.uuid4().hex[:8]}"

        def _settle_audio_result(ok: object, actual_trace: object, mode_name: str) -> tuple[bool, str, str]:
            clean_trace = actual_trace.strip() if isinstance(actual_trace, str) else ""
            if ok is False and clean_trace.upper() == "CANCELLED":
                return False, "", "cancelled"
            if (
                (ok is not True and ok is not False)
                or (ok is True and (not clean_trace or clean_trace.upper() in ("UNCONFIRMED", "CANCELLED")))
                or (ok is False and clean_trace.upper() == "UNCONFIRMED")
            ):
                return False, "", "unconfirmed"
            if ok is True:
                if not self._effective_cancel(is_cancelled):
                    with self._lock:
                        self._active_trace_id = clean_trace
                        self._last_audio_poll_trace_id = None
                        self._last_audio_status = TTSStatus.IN_QUE
                return True, clean_trace, mode_name
            if not self._effective_cancel(is_cancelled):
                with self._lock:
                    if self._active_trace_id is None:
                        self._last_audio_poll_trace_id = None
                        self._last_audio_status = TTSStatus.ERROR
            return False, clean_trace, mode_name

        text_bytes = len(text.encode("utf-8"))
        online_allowed = self._can_use_online_tts(network_online)
        if (not self._prefer_offline) and online_allowed and text_bytes <= 1024:
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            try:
                with self._audio_cancel_scope(is_cancelled):
                    ok, actual_trace = self._audio.play_tts(text, req_trace)
            except Exception:
                return False, "", "unconfirmed"
            settled_ok, settled_trace, settled_mode = _settle_audio_result(ok, actual_trace, "online_tts")
            if settled_ok or settled_mode in ("unconfirmed", "cancelled"):
                return settled_ok, settled_trace, settled_mode
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            if not offline_file:
                return False, settled_trace, "online_tts"

        if offline_file:
            if not self._check_offline_media_ready(offline_file, is_cancelled):
                return False, "", "offline_media_unavailable"
            if self._effective_cancel(is_cancelled):
                return False, "", "cancelled"
            self._assert_admission()
            try:
                with self._audio_cancel_scope(is_cancelled):
                    ok, actual_trace = self._audio.play_media_file(offline_file, req_trace)
            except Exception:
                return False, "", "unconfirmed"
            return _settle_audio_result(ok, actual_trace, "offline_media")

        # P1-R10：强制离线站点/端口（含 hardware 离线或配置离线资产端口缺素材时）严禁落入 online_tts_fallback
        if self._forbid_offline_to_online_fallback(network_online):
            return False, "", "offline_media_unavailable"

        if text_bytes > 1024:
            return False, "", "text_too_long"

        if self._effective_cancel(is_cancelled):
            return False, "", "cancelled"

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
                return TTSStatus.IN_QUE
            self._last_audio_poll_ms = ts

        try:
            status = self._audio.get_audio_status(trace_id)
        except Exception:
            return TTSStatus.UNKNOWN

        with self._lock:
            if self._active_trace_id != trace_id:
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
        extra_trace_ids: Iterable[str] | None = None,
        extra_motion_ids: Iterable[str] | None = None,
        include_active: bool = True,
        stop_hal: bool = True,
    ) -> dict[str, bool]:
        """立即打断语音并复位动作（P0-R06/P0-R07）：支持按目标精确补停，记录逐目标核销明细。"""
        with self._lock:
            active_trace = self._active_trace_id if include_active else None
            active_motion = (self._active_motion_id or "") if include_active else ""

        traces_to_stop: list[str] = []
        raw_traces: list[str] = []
        if active_trace:
            raw_traces.append(active_trace)
        if extra_trace_id.strip():
            raw_traces.append(extra_trace_id.strip())
        if extra_trace_ids:
            for t in extra_trace_ids:
                if isinstance(t, str) and t.strip():
                    raw_traces.append(t.strip())
        for tid in raw_traces:
            if tid and tid not in traces_to_stop:
                traces_to_stop.append(tid)

        tts_succeeded: list[str] = []
        tts_failed: list[str] = []
        tts_stopped = True
        for tid in traces_to_stop:
            try:
                ok_t = self._audio.stop_tts(tid) is True
            except Exception:
                ok_t = False
            if ok_t:
                tts_succeeded.append(tid)
            else:
                tts_failed.append(tid)
                tts_stopped = False

        if stop_hal:
            try:
                hal_stopped = self._audio.stop_hal_audio() is True
            except Exception:
                hal_stopped = False
        else:
            hal_stopped = True

        motions_to_reset: list[str] = []
        raw_motions: list[str] = []
        if active_motion:
            raw_motions.append(active_motion)
        if extra_motion_id.strip():
            raw_motions.append(extra_motion_id.strip())
        if extra_motion_ids:
            for m in extra_motion_ids:
                if isinstance(m, str) and m.strip():
                    raw_motions.append(m.strip())
        for mid in raw_motions:
            if mid not in motions_to_reset:
                motions_to_reset.append(mid)
        stop_motion_mode = "targeted" if motions_to_reset else "none"
        if not motions_to_reset and include_active:
            motions_to_reset.append("")
            stop_motion_mode = "conservative_empty"

        motion_succeeded: list[str] = []
        motion_failed: list[str] = []
        motion_reset = True
        for mid in motions_to_reset:
            try:
                ok_m = self._motion.reset_motion(mid) is True
            except Exception:
                ok_m = False
            if ok_m:
                motion_succeeded.append(mid)
            else:
                motion_failed.append(mid)
                motion_reset = False

        info = {
            "tts_stopped": tts_stopped,
            "hal_audio_stopped": hal_stopped,
            "motion_reset": motion_reset,
        }
        with self._lock:
            if tts_stopped and self._active_trace_id in tts_succeeded:
                self._active_trace_id = None
                self._last_audio_poll_trace_id = None
                self._last_audio_status = TTSStatus.STOP
            if motion_reset and (self._active_motion_id or "") in motion_succeeded:
                self._active_motion_id = None
            self._last_stop_info = dict(info)
            self._last_stop_motion_mode = stop_motion_mode
            self._last_stop_targets = {
                "tts_succeeded": tts_succeeded,
                "tts_failed": tts_failed,
                "motion_succeeded": motion_succeeded,
                "motion_failed": motion_failed,
            }
        return info
