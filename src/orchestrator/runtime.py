"""插件式模块装配器与契约符合度校验工具（供全队集成联调使用）。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from contracts.ports import (
    AuditLogPort,
    HallKnowledgePort,
    PerceptionPort,
    QueueCallPort,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
    TrafficTimingAdvisorPort,
)

from .config_loader import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)
from .state_machine import MissionOrchestrator

REQUIRED_PORTS: dict[str, tuple[type, str]] = {
    "motion_port": (RobotMotionPort, "吴鑫 (src/adapters/)"),
    "audio_port": (RobotAudioPort, "吴鑫 (src/adapters/)"),
    "nav_port": (RobotNavPort, "吴鑫 (src/adapters/)"),
    "safety_port": (RobotSafetyPort, "吴鑫 (src/adapters/)"),
    "signal_port": (SignalSourcePort, "吴鑫 (src/adapters/)"),
    "audit_port": (AuditLogPort, "汪佩琦 (src/dashboard/)"),
}

OPTIONAL_PORTS: dict[str, tuple[type, str]] = {
    "hall_kb_port": (HallKnowledgePort, "汪佩琦 (src/hall_service/)"),
    "queue_port": (QueueCallPort, "汪佩琦 (src/hall_service/)"),
    "perception_port": (PerceptionPort, "尹文卓 (src/perception/)"),
    "timing_advisor_port": (TrafficTimingAdvisorPort, "尹文卓 (src/perception/)"),
}


@dataclass(frozen=True)
class PortBindingStatus:
    name: str
    owner: str
    required: bool
    bound: bool
    compliant: bool


def verify_port_bindings(**ports: Any) -> list[PortBindingStatus]:
    """核对传入的各队员模块实现是否严格满足 src/contracts/ports.py 契约。"""
    results: list[PortBindingStatus] = []
    for name, (proto, owner) in REQUIRED_PORTS.items():
        obj = ports.get(name)
        results.append(
            PortBindingStatus(
                name=name,
                owner=owner,
                required=True,
                bound=obj is not None,
                compliant=(obj is not None and isinstance(obj, proto)),
            )
        )
    for name, (proto, owner) in OPTIONAL_PORTS.items():
        obj = ports.get(name)
        results.append(
            PortBindingStatus(
                name=name,
                owner=owner,
                required=False,
                bound=obj is not None,
                compliant=(True if obj is None else isinstance(obj, proto)),
            )
        )
    return results


def build_orchestrator_from_files(
    site_config_path: str | Path,
    approved_actions_path: str | Path,
    timing_plans_path: str | Path | None = None,
    **ports: Any,
) -> MissionOrchestrator:
    """从声明式配置文件与已校验的队员模块实现装配 MissionOrchestrator。"""
    statuses = verify_port_bindings(**ports)
    failures = [
        f"{s.name} [{s.owner}]: {'未注入' if not s.bound else '不满足 Protocol 契约'}"
        for s in statuses
        if (s.required and not s.compliant) or (s.bound and not s.compliant)
    ]
    if failures:
        raise TypeError("模块契约校验失败：\n - " + "\n - ".join(failures))

    site_cfg = load_site_config(site_config_path)
    actions = load_approved_actions(approved_actions_path)
    plans = load_offline_timing_plans(timing_plans_path) if timing_plans_path else []

    return MissionOrchestrator(
        config=site_cfg,
        approved_actions=actions,
        motion_port=ports["motion_port"],
        audio_port=ports["audio_port"],
        nav_port=ports["nav_port"],
        safety_port=ports["safety_port"],
        signal_port=ports["signal_port"],
        audit_port=ports["audit_port"],
        hall_kb_port=ports.get("hall_kb_port"),
        queue_port=ports.get("queue_port"),
        perception_port=ports.get("perception_port"),
        timing_advisor_port=ports.get("timing_advisor_port"),
        offline_timing_plans=plans,
    )
