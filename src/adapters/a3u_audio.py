"""远征 A3 Ultra 语音播报与音频控制适配器（实现 RobotAudioPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.2 与 7.10.3-4 节，并显式处理以下官方协议细节：
1. TTSService/PlayTTS 与 PlayMediaFile 出参成功字段拼写为 `is_sucess`（同时容错 `is_success`）；
2. PlayTTS 依赖联网且文本 UTF-8 长度严格 <= 1024 字节，超限直接拒绝；
3. 服务端会在请求 trace_id 后追加随机后缀，必须返回服务端实际 trace_id 供追踪与打断；
4. TTSService/StopTTSTraceId 出参 state 固定为 CommonState_UNKNOWN，HTTP 200 即判定成功；
5. HalAudioService/PlayFile 声道字段名为 `channles`，出参成功字段为 `is_success`；
6. GetAudioStatus 与 health_check 均内置 < 1 Hz 频控门控（默认 >= 1.25 s），直接校验 59301 端口且不穿透裸 TCP。
"""

from __future__ import annotations

import logging
import threading
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig, PollingGuardConfig, TTSStatus
from .rpc_client import AimDKRpcClient, MinIntervalGate

logger = logging.getLogger(__name__)

MAX_TTS_UTF8_BYTES = 1024
DEFAULT_PRIORITY_LEVEL = "INTERACTION_L6"
_HEALTH_PROBE_TRACE_ID = "__wuhan_a3u_health_probe__"


def _as_clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


class A3UAudioAdapter:
    """AimDK V3.3 语音播报与 HAL 音频真机适配器（对应 RobotAudioPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        polling_guard: PollingGuardConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        priority_level: str = DEFAULT_PRIORITY_LEVEL,
        monotonic_fn: Callable[[], float] | None = None,
    ) -> None:
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._guard = polling_guard or PollingGuardConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        self._priority_level = priority_level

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
        self._lock = threading.Lock()
        self._last_status_trace_id: str = ""
        self._last_status: TTSStatus = TTSStatus.UNKNOWN
        self._audio_healthy: bool | None = None

    def play_tts(
        self,
        text: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        """联网 TTS 播报，返回 (is_accepted, actual_trace_id)。"""
        cleaned = text.strip()
        if not cleaned:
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
        resp = self._client.post_json(self._play_tts_url, payload)
        return self._parse_tts_submit_response(resp.ok, resp.data, trace_id)

    def play_media_file(
        self,
        file_name: str,
        trace_id: str,
        domain: str = "wuhan_traffic",
    ) -> tuple[bool, str]:
        """离线音频文件播报（无 Wi-Fi 首选），返回 (is_accepted, actual_trace_id)。"""
        cleaned = file_name.strip()
        if not cleaned:
            return False, trace_id

        payload: dict[str, Any] = {
            "file_name": cleaned,
            "priority_level": self._priority_level,
            "domain": domain,
            "trace_id": trace_id,
            "is_interrupted": True,
        }
        resp = self._client.post_json(self._play_media_url, payload)
        return self._parse_tts_submit_response(resp.ok, resp.data, trace_id)

    def get_audio_status(self, trace_id: str) -> TTSStatus:
        """按服务端 trace_id 查询播报状态（内置 < 1 Hz 限流保护）。"""
        normalized_trace = trace_id.strip()
        if not normalized_trace:
            return TTSStatus.NOT_IN_QUE

        if not self._status_gate.try_acquire():
            with self._lock:
                if normalized_trace == self._last_status_trace_id:
                    return self._last_status
            return TTSStatus.UNKNOWN

        resp = self._client.post_json(self._get_status_url, {"trace_id": normalized_trace})
        if not resp.ok:
            with self._lock:
                self._audio_healthy = False
            return TTSStatus.ERROR

        raw_status = ""
        nested = resp.data.get("tts_status")
        if isinstance(nested, dict):
            raw_status = _as_clean_str(nested.get("tts_status"))
        elif isinstance(nested, str):
            raw_status = nested.strip()

        parsed = self._parse_tts_status(raw_status)
        with self._lock:
            self._audio_healthy = True
            self._last_status_trace_id = normalized_trace
            self._last_status = parsed
        return parsed

    def stop_tts(self, trace_id: str) -> bool:
        """按 trace_id 打断播报。官方协议规定 HTTP 200 即为成功，无需校验 state。"""
        normalized_trace = trace_id.strip()
        if not normalized_trace:
            return True

        resp = self._client.post_json(self._stop_tts_url, {"trace_id": normalized_trace})
        if resp.status_code == 200:
            with self._lock:
                if normalized_trace == self._last_status_trace_id:
                    self._last_status = TTSStatus.STOP
            return True
        return False

    def stop_hal_audio(self) -> bool:
        """停止 HAL 底层所有正在播放的音频（急停/强制停止兜底）。"""
        resp = self._client.post_json(self._hal_stop_url, {})
        if not resp.ok:
            return False
        # HalAudioService 使用正确拼写 is_success
        return bool(resp.data.get("is_success", False))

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
        cleaned_name = file_name.strip()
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
        resp = self._client.post_json(self._hal_play_url, payload)
        return resp.ok and bool(resp.data.get("is_success", False))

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
        """无副作用校验 HDU 59301 播报端口可用性（受 < 1 Hz 门控保护，不穿透裸 TCP）。"""
        if not self._status_gate.try_acquire():
            with self._lock:
                return self._audio_healthy is True

        resp = self._client.post_json(self._get_status_url, {"trace_id": _HEALTH_PROBE_TRACE_ID})
        ok = resp.ok and isinstance(resp.data.get("tts_status"), (dict, str))
        with self._lock:
            self._audio_healthy = ok
        return ok

    def _parse_tts_submit_response(
        self,
        http_ok: bool,
        data: dict[str, Any],
        fallback_trace_id: str,
    ) -> tuple[bool, str]:
        if not http_ok:
            with self._lock:
                self._audio_healthy = False
            return False, fallback_trace_id
        # 优先读取官方拼写 `is_sucess`，并兼容未来可能修正的 `is_success`
        accepted = bool(data.get("is_sucess", data.get("is_success", False)))
        server_trace = _as_clean_str(data.get("trace_id")) or fallback_trace_id
        with self._lock:
            self._audio_healthy = True
            if accepted:
                self._last_status_trace_id = server_trace
                self._last_status = TTSStatus.IN_QUE
        return accepted, server_trace

    @staticmethod
    def _parse_tts_status(raw: str) -> TTSStatus:
        for member in TTSStatus:
            if member.value == raw:
                return member
        return TTSStatus.UNKNOWN
