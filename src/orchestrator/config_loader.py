"""跨点位声明式 YAML 配置加载与强校验器（支持 04-12 跨点位迁移）。"""

from __future__ import annotations

from pathlib import Path

import yaml

from contracts.models import (
    AimDKEndpointsConfig,
    ApprovedActionUnit,
    ComplianceConfig,
    PollingGuardConfig,
    SiteConfig,
    TimingPlanOption,
    WindowInfo,
)


def load_site_config(path: str | Path) -> SiteConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    site = raw.get("site", {})
    hall = raw.get("hall_service", {})
    pub = raw.get("traffic_publicity", {})
    perc = raw.get("perception", {})
    return SiteConfig(
        site_id=site["site_id"],
        site_name=site["site_name"],
        robot_model=site.get("robot_model", "远征A3 Ultra（开发版）"),
        mode=site.get("mode", "simulation"),
        network_mode=site.get("network_mode", "offline_lan"),
        indoor_floor_protection_required=site.get("indoor_floor_protection_required", True),
        outdoor_slope_present=site.get("outdoor_slope_present", False),
        signal_ttl_sec=pub.get("signal_ttl_sec", 3.0),
        prefer_offline_audio=pub.get("prefer_offline_audio", True),
        dedup_window_sec=perc.get("dedup_window_sec", 10.0),
        fallback_threshold=hall.get("fallback_threshold", 0.65),
        compliance=ComplianceConfig(**raw.get("compliance", {})),
        aimdk=AimDKEndpointsConfig(**raw.get("aimdk", {})),
        polling_guard=PollingGuardConfig(**raw.get("polling_guard", {})),
        windows=[WindowInfo(**w) for w in hall.get("windows", [])],
    )


def load_approved_actions(path: str | Path) -> dict[str, ApprovedActionUnit]:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    units = [ApprovedActionUnit(**item) for item in raw.get("actions", [])]
    return {unit.action_id: unit for unit in units}


def load_offline_timing_plans(path: str | Path) -> list[TimingPlanOption]:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    if not raw.get("simulation_only", False):
        raise ValueError("离线红绿灯方案配置必须显式标记 simulation_only: true")
    return [TimingPlanOption(**item) for item in raw.get("plans", [])]
