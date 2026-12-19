"""远征 A3 Ultra 语音播报与音频控制适配器（实现 RobotAudioPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.2 与 7.10.3-4 节，并显式处理以下官方协议细节：
1. TTSService/PlayTTS 与 PlayMediaFile 出参成功字段拼写为 `is_sucess`（同时容错 `is_success`）；
2. PlayTTS 依赖联网且文本 UTF-8 长度严格 <= 1024 字节，超限直接拒绝；
3. PlayTTS 通常追加随机后缀，PlayMediaFile 可原样返回 trace_id；查询与打断使用实际回执 ID；
4. TTSService/StopTTSTraceId 出参 state 固定为 CommonState_UNKNOWN，HTTP 200 即判定成功；
5. HalAudioService/PlayFile 声道字段名为 `channles`，出参成功字段为 `is_success`；
6. GetAudioStatus 与 health_check 均内置 < 1 Hz 频控门控（默认 >= 1.25 s），直接校验 59301 端口且不穿透裸 TCP。
"""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig, PollingGuardConfig, TTSStatus
from .offline_speech import HallAudioManifest, valid_media_name
from .rpc_client import AimDKRpcClient, MinIntervalGate, RpcHandoff, RpcResponse

logger = logging.getLogger(__name__)

MAX_TTS_UTF8_BYTES = 1024
_MAX_CACHED_TRACES = 256
_UNCONFIRMED = "UNCONFIRMED"
DEFAULT_PRIORITY_LEVEL = "INTERACTION_L6"
_HEALTH_PROBE_TRACE_ID = "__wuhan_a3u_health_probe__"


def _as_clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


class PlaybackScopeMixin:
    """供同步编排在首次取消检查前固定播放代次，仿真与设备共用。"""

    _lock: threading.Lock
    _preflight: threading.local
    _play_epoch: int
    _stopping: int = 0

    _cancel_fn: ContextVar[Callable[[], bool] | None]

    @contextmanager
    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> Iterator[None]:
        """绑定编排代次检查。内层不得屏蔽外层取消，退出时恢复原上下文。"""
        outer = self._cancel_fn.get()
        invalid = False

        def check() -> bool:
            nonlocal invalid
            if not invalid:
                try:
                    invalid = (outer is not None and outer()) or is_cancelled() is not False
                except Exception:
                    # 无法确认控制权时拒绝新请求，不能回退重播。
                    invalid = True
            return invalid

        token = self._cancel_fn.set(check)
        try:
            yield
        finally:
            self._cancel_fn.reset(token)

    def _cancelled(self) -> bool:
        check = self._cancel_fn.get()
        return check is not None and check()

    def _not_sent(self, legacy: str) -> tuple[bool, str]:
        """旧编排不识别 CANCELLED，未绑定时保留原回执。"""
        return False, "CANCELLED" if self._cancel_fn.get() is not None else legacy

    def _play_ticket(self) -> int | None:
        with self._lock:
            epoch = getattr(self._preflight, "scope", self._play_epoch)
            return None if self._stopping or epoch != self._play_epoch else epoch

    @contextmanager
    def playback_scope(self) -> Iterator[Callable[[], bool]]:
        """在同一线程包住整个业务请求。嵌套调用继承外层停止状态。"""
        previous = getattr(self._preflight, "scope", None)
        nested = hasattr(self._preflight, "scope")
        epoch = self._play_ticket()
        self._preflight.scope = epoch

        def cancelled() -> bool:
            with self._lock:
                return bool(self._stopping) or epoch != self._play_epoch

        try:
            yield cancelled
        finally:
            if nested:
                self._preflight.scope = previous
            else:
                del self._preflight.scope
                self._preflight.ticket = None


class A3UAudioAdapter(PlaybackScopeMixin):
    """AimDK V3.3 语音播报与 HAL 音频真机适配器（对应 RobotAudioPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        polling_guard: PollingGuardConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        priority_level: str = DEFAULT_PRIORITY_LEVEL,
        monotonic_fn: Callable[[], float] | None = None,
        *,
        media_ready: Callable[[str], bool] | None = None,
        tts_online: bool = True,
        require_offline_media: bool = False,
        hall: HallAudioManifest | None = None,
    ) -> None:
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._guard = polling_guard or PollingGuardConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        self._priority_level = priority_level
        self._media_ready = media_ready
        self._tts_online = tts_online
        self._require_offline_media = require_offline_media or not tts_online
        self._hall = hall

        tts_base = f"http://{self._endpoints.hdu_ip}:{self._endpoints.tts_rpc_port}"
        hal_base = f"http://{self._endpoints.hdu_ip}:{self._endpoints.hal_audio_rpc_port}"
        vol_base = f"http://{self._endpoints.hdu_ip}:{self._endpoints.volume_rpc_port}"

        self._play_tts_url = f"{tts_base}/rpc/aimdk.protocol.TTSService/PlayTTS"
        self._play_media_url = f"{tts_base}/rpc/aimdk.protocol.TTSService/PlayMediaFile"
        self._get_status_url = f"{tts_base}/rpc/aimdk.protocol.TTSService/GetAudioStatus"
        self._stop_tts_url = f"{tts_base}/rpc/aimdk.protocol.TTSService/StopTTSTraceId"
        self._hal_play_url = f"{hal_base}/rpc/aimdk.protocol.HalAudioService/PlayFile"
        self._hal_stop_url = f"{hal_base}/rpc/aimdk.protocol.HalAudioService/StopPlay"
        self._volume_url = (
            f"{vol_base}/rpc/aimdk.protocol.RobotFunctionSettingService/ConfigControl"
        )

        self._status_gate = MinIntervalGate(
            self._guard.audio_poll_interval_sec,
            monotonic_fn=monotonic_fn,
        )
        self._status_gate.bind(self._client, self._get_status_url, 1.000001)
        self._lock = threading.Lock()
        self._play_epoch = 0
        self._handoffs: set[RpcHandoff] = set()
        self._preflight = threading.local()
        self._cancel_fn = ContextVar("audio_cancel_fn", default=None)
        self._online_epochs: OrderedDict[str, int | None] = OrderedDict()
        self._stopping = 0
        self._statuses: OrderedDict[str, TTSStatus] = OrderedDict()
        self._pending_polls: dict[str, object] = {}
        # 仅用于拦截同一请求的离线回退。请求号不能充当设备的播放追踪号。
        self._unconfirmed_tts: OrderedDict[str, None] = OrderedDict()
        self._latest_probe: object | None = None
        self._audio_healthy: bool | None = None

    def _submit_audio(self, epoch: int | None, url: str, payload: dict) -> RpcResponse | None:
        """在提交边界复查代次。已进入传输的请求仍需按真实回执结算。"""
        def commit() -> bool:
            # 授权只核对业务资格，尚未领取的传输可以继续撤销。
            with self._lock:
                if self._stopping or epoch != self._play_epoch or self._cancelled():
                    return False
                if self._hall and url == self._play_media_url:
                    return self._hall.authorize_play(payload["file_name"], payload["trace_id"])
                return True

        handoff = RpcHandoff(commit, self._cancelled)
        with self._lock:
            if self._stopping or epoch != self._play_epoch:
                return None
            self._handoffs.add(handoff)
        try:
            return self._client.post_guarded(url, payload, handoff)
        finally:
            with self._lock:
                self._handoffs.discard(handoff)

    def _stop_audio(self, url: str, payload: dict) -> RpcResponse:
        """先作废旧请求，再发停音。失败或并发停止也不能恢复旧请求。"""
        with self._lock:
            self._play_epoch += 1
            for handoff in self._handoffs:
                handoff.revoke()
            self._handoffs.clear()
            if self._hall:
                self._hall.invalidate()
            self._stopping += 1
        try:
            return self._client.post_json(url, payload)
        finally:
            with self._lock:
                self._stopping -= 1

    def play_tts(
        self,
        text: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        """联网 TTS 播报，返回 (is_accepted, actual_trace_id)。"""
        epoch = self._play_ticket()
        if self._cancelled():
            return False, "CANCELLED"
        cleaned = text.strip()
        # 编排在没有离线文件时仍可能尝试 TTS，离线站点禁止向公网通道降级。
        if not cleaned or not self._tts_online:
            return False, trace_id
        if len(cleaned.encode("utf-8")) > MAX_TTS_UTF8_BYTES:
            logger.warning("PlayTTS 文本超过 1024 字节上限，已拦截: trace_id=%s", trace_id)
            return False, trace_id

        payload: dict[str, Any] = {
            "text": cleaned,
            "priority_level": self._priority_level,
            "domain": domain,
            "trace_id": trace_id,
            "is_interrupted": True,
        }
        with self._lock:
            self._online_epochs[trace_id] = epoch
            self._online_epochs.move_to_end(trace_id)
            if len(self._online_epochs) > _MAX_CACHED_TRACES:
                self._online_epochs.popitem(last=False)
        resp = self._submit_audio(epoch, self._play_tts_url, payload)
        if resp is None:
            # 防止编排把被抢占的在线请求重发为离线播报。
            return self._not_sent(_UNCONFIRMED)
        return self._parse_tts_submit_response(resp.ok, resp.data, trace_id, online=True)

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
        """供同步执行器在动作前检查当次文件。每次询问 HDU，绝不触发播放或复用健康状态。"""
        if not valid_media_name(file_name) or not callable(self._media_ready):
            return False
        if self._hall and not self._hall.purpose(file_name):
            return False
        try:
            return self._media_ready(file_name) is True
        except Exception as exc:
            logger.warning("HDU 音频核验失败 (%s)", type(exc).__name__)
            return False

    def play_media_file(
        self,
        file_name: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        """离线音频文件播报（无 Wi-Fi 首选），返回 (is_accepted, actual_trace_id)。"""
        epoch = self._play_ticket()
        cleaned = file_name.strip()
        if epoch is None or self._cancelled():
            return self._not_sent(trace_id)
        if not cleaned or not trace_id.strip():
            return False, trace_id
        # execute_unit 在在线播报返回 False 时会用原请求号回退，受理不明时禁止重播。
        with self._lock:
            if trace_id in self._unconfirmed_tts:
                return False, _UNCONFIRMED
            if self._online_epochs.get(trace_id, epoch) != epoch:
                return False, trace_id

        ticket = getattr(self._preflight, "ticket", None)
        self._preflight.ticket = None
        if ticket and ticket[0] == cleaned and ticket[1] != epoch:
            return False, trace_id
        if not self._check_media(cleaned):
            if self._hall:
                self._hall.revoke(cleaned)
            return False, trace_id

        payload: dict[str, Any] = {
            "file_name": cleaned,
            "priority_level": self._priority_level,
            "domain": domain,
            "trace_id": trace_id,
            "is_interrupted": True,
        }
        resp = self._submit_audio(epoch, self._play_media_url, payload)
        if resp is None:
            if self._cancelled() or self._play_ticket() != epoch:
                return self._not_sent(trace_id)
            return False, trace_id
        return self._parse_tts_submit_response(resp.ok, resp.data, trace_id)

    def _remember_status_locked(self, trace: str, status: TTSStatus) -> None:
        """按播报 ID 更新有限缓存，并作废该 ID 之前发出的查询。调用时须持锁。"""
        self._pending_polls.pop(trace, None)
        self._statuses[trace] = status
        self._statuses.move_to_end(trace)
        if len(self._statuses) > _MAX_CACHED_TRACES:
            self._statuses.popitem(last=False)

    @staticmethod
    def _status_response_ok(resp: RpcResponse) -> bool:
        """查询与健康探测共用同一校验，兼容字符串和嵌套状态两种响应。"""
        return resp.ok and isinstance(resp.data.get("tts_status"), (dict, str))

    def get_audio_status(self, trace_id: str) -> TTSStatus:
        """按播报 ID 查询，所有任务与健康探测共用同一频控。"""
        trace = trace_id.strip()
        if not trace:
            return TTSStatus.NOT_IN_QUE

        with self._lock:
            if not self._status_gate.try_acquire():
                return self._statuses.get(trace, TTSStatus.UNKNOWN)
            # 先登记本次查询，再释放锁发 RPC，避免网络等待挡住停音。
            token = object()
            self._pending_polls[trace] = self._latest_probe = token

        resp = self._client.post_json(self._get_status_url, {"trace_id": trace})
        status = TTSStatus.ERROR
        if resp.ok:
            raw = resp.data.get("tts_status")
            if isinstance(raw, dict):
                raw = raw.get("tts_status")
            status = self._parse_tts_status(_as_clean_str(raw))

        with self._lock:
            if self._pending_polls.get(trace) is not token:
                return self._statuses.get(trace, TTSStatus.UNKNOWN)
            if self._latest_probe is token:
                self._audio_healthy = self._status_response_ok(resp)
            self._remember_status_locked(trace, status)
            return status

    def stop_tts(self, trace_id: str) -> bool:
        """按 trace_id 打断播报。官方协议规定 HTTP 200 即为成功，无需校验 state。"""
        normalized_trace = trace_id.strip()
        if not normalized_trace:
            return True

        resp = self._stop_audio(self._stop_tts_url, {"trace_id": normalized_trace})
        if resp.status_code == 200:
            with self._lock:
                self._remember_status_locked(normalized_trace, TTSStatus.STOP)
            return True
        return False

    def stop_hal_audio(self) -> bool:
        """停止 HAL 底层所有正在播放的音频（急停/强制停止兜底）。"""
        resp = self._stop_audio(self._hal_stop_url, {})
        if not resp.ok or resp.data.get("is_success") is not True:
            return False
        with self._lock:
            # HAL 回执不等于每个 TTS 任务的停止确认。作废旧查询，保留已知终态。
            self._pending_polls.clear()
            for trace, status in self._statuses.items():
                if status in (TTSStatus.BEGIN, TTSStatus.PLAYING, TTSStatus.IN_QUE):
                    self._statuses[trace] = TTSStatus.UNKNOWN
        return True

    def play_hal_file(
        self,
        file_name: str,
        file_path: str = "",
        priority: str = "DEFAULT",
        priority_weight: int = 0,
        channels: int = 0,
        samplerate: int = 0,
        pkg_name: str = "",
    ) -> bool:
        """通过 HAL 通道直接播放离线音频（官方字段名为 channles，.pcm 必传声道与采样率）。"""
        epoch = self._play_ticket()
        cleaned_name = file_name.strip()
        if self._hall is not None or self._require_offline_media:
            return False
        if not cleaned_name:
            return False
        if cleaned_name.lower().endswith(".pcm") and (channels <= 0 or samplerate <= 0):
            logger.warning("HAL 播放 .pcm 必须提供有效的 channels 与 samplerate: %s", cleaned_name)
            return False

        payload: dict[str, Any] = {
            "pkg_name": pkg_name,
            "file_name": cleaned_name,
            "file_path": file_path,
            "priority": priority,
            "priority_weight": int(priority_weight),
            "channles": int(channels),  # 官方 AimDK V3.3 协议字面拼写
            "samplerate": int(samplerate),
        }
        resp = self._submit_audio(epoch, self._hal_play_url, payload)
        if resp is None:
            return False
        return resp.ok and resp.data.get("is_success") is True

    def get_system_volume(self) -> int | None:
        """读取系统音量（0-100），失败返回 None。"""
        payload: dict[str, Any] = {
            "operation": "ConfigControlOperation_GetConfig",
            "configs": {"key": "SystemVolume", "value": ""},
        }
        resp = self._client.post_json(self._volume_url, payload)
        if not resp.ok:
            return None
        configs = resp.data.get("configs")
        if isinstance(configs, dict) and configs.get("value") is not None:
            raw_val = configs["value"]
            if isinstance(raw_val, bool):
                return None
            try:
                return int(str(raw_val).strip())
            except ValueError:
                return None
        return None

    def set_system_volume(self, volume: int) -> bool:
        """设置系统音量（范围 0-100）。"""
        if isinstance(volume, bool) or not (0 <= int(volume) <= 100):
            return False
        payload: dict[str, Any] = {
            "operation": "ConfigControlOperation_SetConfig",
            "configs": {"key": "SystemVolume", "value": str(int(volume))},
        }
        resp = self._client.post_json(self._volume_url, payload)
        if not resp.ok:
            return False
        state = resp.data.get("state")
        return state in (None, "CommonState_SUCCESS")

    def health_check(self) -> bool:
        """检查离线核验能力和 HDU 播报服务。具体素材由 media_ready 逐次检查。"""
        if self._require_offline_media and not callable(self._media_ready):
            return False
        with self._lock:
            if not self._status_gate.try_acquire():
                return self._status_gate.owns_latest() and self._audio_healthy is True
            token = self._latest_probe = object()

        resp = self._client.post_json(self._get_status_url, {"trace_id": _HEALTH_PROBE_TRACE_ID})
        ok = self._status_response_ok(resp)
        with self._lock:
            if self._latest_probe is token:
                self._audio_healthy = ok
            return self._audio_healthy is True

    def _parse_tts_submit_response(
        self,
        http_ok: bool,
        data: dict[str, Any],
        fallback_trace_id: str,
        *,
        online: bool = False,
    ) -> tuple[bool, str]:
        """仅明确拒绝允许自动降级，超时、回执畸形和受理缺号均留待人工核对。"""
        # 优先使用协议拼写，兼容 is_success。文件播放允许原样返回追踪号。
        flag = data.get("is_sucess", data.get("is_success"))
        raw_trace = data.get("trace_id")
        server_trace = raw_trace.strip() if isinstance(raw_trace, str) else ""
        accepted = http_ok and flag is True and bool(server_trace)
        rejected = http_ok and flag is False
        unconfirmed = not (accepted or rejected)
        if unconfirmed:
            logger.warning("播报结果未确认，禁止自动重发，请核对请求 %s", fallback_trace_id)
        with self._lock:
            self._latest_probe = None
            self._audio_healthy = not unconfirmed
            if online and fallback_trace_id:
                self._unconfirmed_tts.pop(fallback_trace_id, None)
                if unconfirmed:
                    self._unconfirmed_tts[fallback_trace_id] = None
                    if len(self._unconfirmed_tts) > _MAX_CACHED_TRACES:
                        self._unconfirmed_tts.popitem(last=False)
            if accepted:
                self._remember_status_locked(server_trace, TTSStatus.IN_QUE)
                return True, server_trace
        if unconfirmed:
            return False, _UNCONFIRMED
        return False, server_trace or fallback_trace_id

    @staticmethod
    def _parse_tts_status(raw: str) -> TTSStatus:
        for member in TTSStatus:
            if member.value == raw:
                return member
        return TTSStatus.UNKNOWN
