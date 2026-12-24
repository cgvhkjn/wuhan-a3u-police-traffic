"""A3U 硬件适配层与模拟测试源统一导出（吴鑫负责模块）。

支持按 SiteConfig.mode（"hardware" | "simulation"）装配五个基础端口，可另注入离线语音资产端口：
- RobotMotionPort
- RobotAudioPort
- RobotNavPort
- RobotSafetyPort
- SignalSourcePort
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from contracts.models import ApprovedActionUnit, LampPhase, SiteConfig
from contracts.ports import (
    OfflineSpeechAssetPort,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
)
from .a3u_audio import A3UAudioAdapter
from .a3u_motion import A3UMotionAdapter, MotionUnconfirmedError
from .a3u_nav import A3UNavAdapter, LocalizationProvider, NavLocalizationProof
from .a3u_safety import A3USafetyAdapter, Ros2EmergencySubscriber
from .hdu_speech import HduSpeechClient, create_hdu_server
from .offline_speech import (
    HallAudioManifest, OfflineSpeechAdapter, approved_action_maps, check_hall_inventory,
)
from .mock_adapters import (
    SimAudioAdapter,
    SimMotionAdapter,
    SimMotionRecord,
    SimNavAdapter,
    SimSafetyAdapter,
)
from .rpc_client import AimDKRpcClient, MinIntervalGate, RpcResponse, RpcTransport
from .signal_source import HttpTestSignalSourceAdapter, MockSignalSourceAdapter


@dataclass(frozen=True)
class AdapterBundle:
    """适配器端口集合，可直接解包传给 MissionOrchestrator / build_orchestrator_from_files。"""

    motion_port: RobotMotionPort
    audio_port: RobotAudioPort
    nav_port: RobotNavPort
    safety_port: RobotSafetyPort
    signal_port: SignalSourcePort
    offline_speech_port: OfflineSpeechAssetPort | None = None

    def as_orchestrator_kwargs(self) -> dict[str, Any]:
        """转换为编排层构造函数所需的关键字参数字典。"""
        ports: dict[str, Any] = {
            "motion_port": self.motion_port,
            "audio_port": self.audio_port,
            "nav_port": self.nav_port,
            "safety_port": self.safety_port,
            "signal_port": self.signal_port,
        }
        if self.offline_speech_port is not None:
            ports["offline_speech_port"] = self.offline_speech_port
        return ports


def build_adapters_from_site_config(
    site_config: SiteConfig,
    *,
    rpc_client: AimDKRpcClient | None = None,
    test_signal_url: str | None = None,
    initial_mock_phase: LampPhase = LampPhase.RED,
    require_motion_mode_for_health: bool = True,
    offline_speech_port: OfflineSpeechAdapter | HduSpeechClient | None = None,
    approved_actions: Mapping[str, ApprovedActionUnit] | None = None,
    localization_provider: LocalizationProvider | None = None,
    localization_now_ms: Callable[[], int] | None = None,
) -> AdapterBundle:
    """按 SiteConfig 一键装配真机（hardware）或本地仿真（simulation）适配层。

    Args:
        site_config: 已通过合规校验的站点声明式配置。
        rpc_client: 可选共享同步 RPC 客户端（测试或自定义连接池时注入）。
        test_signal_url: 可选局域网隔离测试信号灯 GET 地址；未传时使用本地 Mock 信号源。
        initial_mock_phase: 本地 Mock 信号源的初始相位。
        offline_speech_port: 跨机注入 HduSpeechClient，同机或仿真可传 OfflineSpeechAdapter。
            离线或首选离线的硬件缺少核验能力时自检失败。纯仿真可不注入。
        approved_actions: 与编排层共用的审核表。显式提供时全量替换模板，禁止空表回退。
        require_motion_mode_for_health: 硬件装配默认要求自检确认 MOTION 模式。
        localization_provider: 受信任的非阻塞定位快照读取器。未接入时硬件规划拒发。
        localization_now_ms: 与定位观测和编排同一时间基准的毫秒时钟，默认 Unix 毫秒。
    """
    signal_port: SignalSourcePort
    if test_signal_url:
        signal_port = HttpTestSignalSourceAdapter(
            endpoint_url=test_signal_url,
            rpc_client=rpc_client,
        )
    else:
        signal_port = MockSignalSourceAdapter(initial_phase=initial_mock_phase)

    # 主控与 HDU 分别按本站清单核验，不修改外部传入的可复用端口。
    motions = audio = None
    if approved_actions is not None:
        motions, audio = approved_action_maps(approved_actions)
    if isinstance(offline_speech_port, (OfflineSpeechAdapter, HduSpeechClient)):
        offline_speech_port = offline_speech_port.for_site(site_config, action_audio=audio)
        hall = offline_speech_port.hall
    else:
        hall = HallAudioManifest.from_site(site_config, audio)
    if motions is not None:
        hall.bind_motions(motions)
    check = getattr(offline_speech_port, "media_ready", None)

    def guard(motion: str) -> bool:
        offline = site_config.prefer_offline_audio or site_config.network_mode != "online_lan"
        return hall.admit_motion(motion, offline)

    if site_config.mode == "hardware":
        if (
            isinstance(offline_speech_port, HduSpeechClient)
            and offline_speech_port.hdu_ip != site_config.aimdk.hdu_ip
        ):
            raise ValueError("语音制备与播放必须指向同一台 HDU")
        client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        if (
            isinstance(offline_speech_port, OfflineSpeechAdapter)
            and offline_speech_port.simulation_only and not client.uses_custom_transport
        ):
            raise ValueError("未审核的模拟素材禁止装配到真实传输")
        return AdapterBundle(
            motion_port=A3UMotionAdapter(
                endpoints=site_config.aimdk,
                rpc_client=client,
                require_motion_mode_for_health=require_motion_mode_for_health,
                media_guard=guard, hall=hall,
            ),
            offline_speech_port=offline_speech_port,
            audio_port=A3UAudioAdapter(
                media_ready=check,
                hall=hall,
                require_offline_media=site_config.prefer_offline_audio,
                tts_online=site_config.network_mode == "online_lan",
                endpoints=site_config.aimdk,
                polling_guard=site_config.polling_guard,
                rpc_client=client,
            ),
            nav_port=A3UNavAdapter(
                endpoints=site_config.aimdk,
                polling_guard=site_config.polling_guard,
                rpc_client=client,
                site_id=site_config.site_id,
                expected_map_id=getattr(getattr(site_config, "patrol", None), "map_id", None),
                localization_provider=localization_provider,
                localization_now_ms=localization_now_ms,
            ),
            safety_port=A3USafetyAdapter(
                endpoints=site_config.aimdk,
                polling_guard=site_config.polling_guard,
                rpc_client=client,
            ),
            signal_port=signal_port,
        )

    if site_config.mode == "simulation":
        tts_online = site_config.network_mode == "online_lan"
        return AdapterBundle(
            motion_port=SimMotionAdapter(media_guard=guard, hall=hall),
            offline_speech_port=offline_speech_port,
            audio_port=SimAudioAdapter(tts_online=tts_online, media_ready=check, hall=hall),
            nav_port=SimNavAdapter(),
            safety_port=SimSafetyAdapter(),
            signal_port=signal_port,
        )

    raise ValueError(f"不支持的站点运行模式: {site_config.mode!r}（仅支持 hardware | simulation）")


__all__ = [
    "A3UAudioAdapter",
    "A3UMotionAdapter",
    "A3UNavAdapter",
    "A3USafetyAdapter",
    "AdapterBundle",
    "AimDKRpcClient",
    "HduSpeechClient",
    "HttpTestSignalSourceAdapter",
    "OfflineSpeechAdapter",
    "check_hall_inventory",
    "create_hdu_server",
    "MinIntervalGate",
    "MotionUnconfirmedError",
    "NavLocalizationProof",
    "MockSignalSourceAdapter",
    "Ros2EmergencySubscriber",
    "RpcResponse",
    "RpcTransport",
    "SimAudioAdapter",
    "SimMotionAdapter",
    "SimMotionRecord",
    "SimNavAdapter",
    "SimSafetyAdapter",
    "build_adapters_from_site_config",
]
