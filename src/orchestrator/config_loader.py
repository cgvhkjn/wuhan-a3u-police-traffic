"""跨点位声明式 YAML 配置加载与强校验器（支持 04-12 跨点位迁移）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from contracts.models import (
    AimDKEndpointsConfig,
    ApprovedActionUnit,
    ComplianceConfig,
    PatrolConfig,
    PatrolWaypoint,
    PollingGuardConfig,
    SiteConfig,
    TimingPlanOption,
    WindowInfo,
)


def _require_strict_bool(value: Any, field_name: str) -> bool:
    """严格布尔校验：拒绝 YAML 字符串 'false'/'true' 或整数隐式强转。"""
    if not isinstance(value, bool):
        raise ValueError(
            f"配置字段 {field_name} 必须为布尔类型（true/false），当前值={value!r}（{type(value).__name__}）"
        )
    return value


def _require_mapping(value: Any, field_name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"配置节 {field_name} 必须为映射对象，当前类型={type(value).__name__}")
    return value


def load_site_config(path: str | Path) -> SiteConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if raw is None:
        raw = {}
    root = _require_mapping(raw, "root")
    site = _require_mapping(root.get("site", {}), "site")
    hall = _require_mapping(root.get("hall_service", {}), "hall_service")
    pub = _require_mapping(root.get("traffic_publicity", {}), "traffic_publicity")
    perc = _require_mapping(root.get("perception", {}), "perception")
    comp_raw = _require_mapping(root.get("compliance", {}), "compliance")
    aimdk_raw = _require_mapping(root.get("aimdk", {}), "aimdk")
    poll_raw = _require_mapping(root.get("polling_guard", {}), "polling_guard")

    for key in (
        "allow_real_traffic_command",
        "allow_identity_recognition",
        "allow_auto_enforcement",
        "allow_real_signal_control",
        "allow_police_intranet_link",
        "require_human_review",
    ):
        if key in comp_raw:
            _require_strict_bool(comp_raw[key], f"compliance.{key}")

    indoor_prot = _require_strict_bool(
        site.get("indoor_floor_protection_required", True),
        "site.indoor_floor_protection_required",
    )
    outdoor_slope = _require_strict_bool(
        site.get("outdoor_slope_present", False),
        "site.outdoor_slope_present",
    )
    prefer_offline = _require_strict_bool(
        pub.get("prefer_offline_audio", True),
        "traffic_publicity.prefer_offline_audio",
    )
    hall_audio_muted = _require_strict_bool(
        hall.get("audio_muted", False),
        "hall_service.audio_muted",
    )
    hall_fallback_audio_raw = hall.get("fallback_audio_file", "")
    if not isinstance(hall_fallback_audio_raw, str):
        raise ValueError("配置字段 hall_service.fallback_audio_file 必须为字符串")
    hall_doc_audio_raw = hall.get("doc_audio_map", {})
    if hall_doc_audio_raw is None:
        hall_doc_audio_raw = {}
    hall_doc_audio_map_raw = _require_mapping(hall_doc_audio_raw, "hall_service.doc_audio_map")
    hall_doc_audio_map: dict[str, str] = {}
    for doc_id, audio_file in hall_doc_audio_map_raw.items():
        if not isinstance(doc_id, str) or not doc_id.strip():
            raise ValueError("配置字段 hall_service.doc_audio_map 的键必须为非空字符串 doc_id")
        if not isinstance(audio_file, str) or not audio_file.strip():
            raise ValueError(f"配置字段 hall_service.doc_audio_map[{doc_id!r}] 必须为非空音频文件名")
        hall_doc_audio_map[doc_id.strip()] = audio_file.strip()

    windows_raw = hall.get("windows", [])
    if not isinstance(windows_raw, list):
        raise ValueError("配置字段 hall_service.windows 必须为列表")

    patrol_cfg: PatrolConfig | None = None
    if "patrol" in root and root["patrol"] is not None:
        patrol_raw = _require_mapping(root["patrol"], "patrol")
        waypoints_raw = patrol_raw.get("waypoints", [])
        if not isinstance(waypoints_raw, list):
            raise ValueError("配置字段 patrol.waypoints 必须为列表")
        parsed_waypoints = [
            PatrolWaypoint(
                **{
                    k: v
                    for k, v in _require_mapping(wp, "patrol.waypoints[]").items()
                    if k in ("target_id", "name", "x", "y", "angle")
                }
            )
            for wp in waypoints_raw
        ]
        patrol_cfg = PatrolConfig(
            map_id=patrol_raw.get("map_id"),
            route_id=str(patrol_raw.get("route_id", "") or "").strip(),
            waypoints=parsed_waypoints,
        )

    return SiteConfig(
        site_id=site["site_id"],
        site_name=site["site_name"],
        robot_model=site.get("robot_model", "远征A3 Ultra（开发版）"),
        mode=site.get("mode", "simulation"),
        network_mode=site.get("network_mode", "offline_lan"),
        indoor_floor_protection_required=indoor_prot,
        outdoor_slope_present=outdoor_slope,
        signal_ttl_sec=pub.get("signal_ttl_sec", 3.0),
        prefer_offline_audio=prefer_offline,
        hall_audio_muted=hall_audio_muted,
        hall_fallback_audio_file=hall_fallback_audio_raw.strip(),
        hall_doc_audio_map=hall_doc_audio_map,
        dedup_window_sec=perc.get("dedup_window_sec", 10.0),
        fallback_threshold=hall.get("fallback_threshold", 0.65),
        compliance=ComplianceConfig(**comp_raw),
        aimdk=AimDKEndpointsConfig(**aimdk_raw),
        polling_guard=PollingGuardConfig(**poll_raw),
        windows=[WindowInfo(**_require_mapping(w, "hall_service.windows[]")) for w in windows_raw],
        patrol=patrol_cfg,
    )


def load_approved_actions(path: str | Path) -> dict[str, ApprovedActionUnit]:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if raw is None:
        raw = {}
    root = _require_mapping(raw, "approved_actions")
    actions_raw = root.get("actions")
    if not isinstance(actions_raw, list) or len(actions_raw) == 0:
        raise ValueError("审核动作配置字段 actions 必须为非空列表")

    result: dict[str, ApprovedActionUnit] = {}
    for idx, item in enumerate(actions_raw):
        unit = ApprovedActionUnit(**_require_mapping(item, f"actions[{idx}]"))
        if unit.action_id in result:
            raise ValueError(f"审核动作配置 actions 中存在重复 action_id: {unit.action_id}")
        result[unit.action_id] = unit
    return result


def load_offline_timing_plans(path: str | Path) -> list[TimingPlanOption]:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if raw is None:
        raw = {}
    root = _require_mapping(raw, "offline_timing_plans")
    if "simulation_only" not in root:
        raise ValueError("离线红绿灯方案配置必须显式标记 simulation_only: true")
    sim_only = _require_strict_bool(root["simulation_only"], "simulation_only")
    if not sim_only:
        raise ValueError("离线红绿灯方案配置必须显式标记 simulation_only: true")

    plans_raw = root.get("plans")
    if not isinstance(plans_raw, list) or len(plans_raw) == 0:
        raise ValueError("离线红绿灯方案配置字段 plans 必须为非空列表")

    default_intersection_id = str(root.get("intersection_id", "") or "").strip()
    plans: list[TimingPlanOption] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(plans_raw):
        item_map = dict(_require_mapping(item, f"plans[{idx}]"))
        if not str(item_map.get("intersection_id", "") or "").strip() and default_intersection_id:
            item_map["intersection_id"] = default_intersection_id
        opt = TimingPlanOption(**item_map)
        if opt.plan_id in seen_ids:
            raise ValueError(f"离线红绿灯方案 plans 中存在重复 plan_id: {opt.plan_id}")
        seen_ids.add(opt.plan_id)
        plans.append(opt)
    return plans
