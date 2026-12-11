"""A3U 硬件适配层与模拟测试源统一导出（吴鑫负责模块）。

支持按 SiteConfig.mode（"hardware" | "simulation"）一键装配全部 5 个契约端口：
- RobotMotionPort
- RobotAudioPort
- RobotNavPort
- RobotSafetyPort
- SignalSourcePort
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from contracts.models import LampPhase, SiteConfig
from contracts.ports import (
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
)
from .a3u_audio import A3UAudioAdapter
from .a3u_motion import A3UMotionAdapter
from .a3u_nav import A3UNavAdapter
from .a3u_safety import A3USafetyAdapter, Ros2EmergencySubscriber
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

    def as_orchestrator_kwargs(self) -> dict[str, Any]:
        """转换为编排层构造函数所需的关键字参数字典。"""
        return {
            "motion_port": self.motion_port,
            "audio_port": self.audio_port,
            "nav_port": self.nav_port,
            "safety_port": self.safety_port,
            "signal_port": self.signal_port,
        }


def build_adapters_from_site_config(
    site_config: SiteConfig,
    *,
    rpc_client: AimDKRpcClient | None = None,
    test_signal_url: str | None = None,
    initial_mock_phase: LampPhase = LampPhase.RED,
    require_motion_mode_for_health: bool = False,
) -> AdapterBundle:
    """按 SiteConfig 一键装配真机（hardware）或本地仿真（simulation）适配层。

    Args:
        site_config: 已通过合规校验的站点声明式配置。
        rpc_client: 可选共享同步 RPC 客户端（测试或自定义连接池时注入）。
        test_signal_url: 可选局域网隔离测试信号灯 GET 地址；未传时使用本地 Mock 信号源。
        initial_mock_phase: 本地 Mock 信号源的初始相位。
        require_motion_mode_for_health: 真机模式下是否要求 health_check 校验 MOTION 模式。
    """
    signal_port: SignalSourcePort
    if test_signal_url:
        signal_port = HttpTestSignalSourceAdapter(
            endpoint_url=test_signal_url,
            rpc_client=rpc_client,
        )
    else:
        signal_port = MockSignalSourceAdapter(initial_phase=initial_mock_phase)

    if site_config.mode == "hardware":
        client = rpc_client or AimDKRpcClient(timeout_sec=1.5)
        return AdapterBundle(
            motion_port=A3UMotionAdapter(
                endpoints=site_config.aimdk,
                rpc_client=client,
                require_motion_mode_for_health=require_motion_mode_for_health,
            ),
            audio_port=A3UAudioAdapter(
                endpoints=site_config.aimdk,
                polling_guard=site_config.polling_guard,
                rpc_client=client,
            ),
            nav_port=A3UNavAdapter(
                endpoints=site_config.aimdk,
                polling_guard=site_config.polling_guard,
                rpc_client=client,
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
            motion_port=SimMotionAdapter(),
            audio_port=SimAudioAdapter(tts_online=tts_online),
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
    "HttpTestSignalSourceAdapter",
    "MinIntervalGate",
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
