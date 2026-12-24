"""无公网、无真机的演示装配。所有数据和设备状态均为模拟。"""

from __future__ import annotations

import time
from pathlib import Path

from adapters import SimSafetyAdapter, build_adapters_from_site_config
from contracts.models import (
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    VisionEvent,
)
from hall_service import DualSourceQueueService, load_default_knowledge_base
from orchestrator import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)

from .audit_store import SQLiteAuditLogStore


class SyntheticTraffic:
    """演示依赖替身。只输出匿名固定数据和示例方案。"""

    def __init__(self, site_id: str = "") -> None:
        self.bound_site_id = site_id

    def poll_events(self) -> list[VisionEvent]:
        return []

    def health_check(self) -> bool:
        return True

    def get_flow_snapshot(self, intersection_id: str, period_label: str) -> TrafficFlowSnapshot:
        return TrafficFlowSnapshot(
            intersection_id=intersection_id, period_label=period_label,
            main_queue_len=8, branch_queue_len=4, pedestrian_count=5,
            timestamp_ms=int(time.time() * 1000), source_site_id=self.bound_site_id,
        )

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption],
    ) -> TimingRecommendation:
        if not plans:
            raise ValueError("没有可用的离线模拟配时方案")
        selected = next(
            (plan for plan in plans if snapshot.period_label in plan.applicable_periods),
            plans[0],
        )
        return TimingRecommendation(
            intersection_id=snapshot.intersection_id, recommended_plan_id=selected.plan_id,
            recommended_plan_name=selected.name,
            rationale=f"演示数据：主路 {snapshot.main_queue_len}，支路 {snapshot.branch_queue_len}，"
            f"行人 {snapshot.pedestrian_count}。{selected.rationale}",
            simulation_only=True,
        )


def build_demo_dashboard(
    config_dir: Path, store: SQLiteAuditLogStore, model_dir: str | None = None
) -> dict:
    config = load_site_config(config_dir / "scene_template.yaml")
    if config.mode != "simulation" or config.network_mode != "offline_lan":
        raise ValueError("看板演示要求 simulation 和 offline_lan 配置")
    # 隔离演示不随包分发大厅录音，问答与叫号使用看板的静音展示模式。
    config.hall_audio_muted = True
    plans = load_offline_timing_plans(config_dir / "traffic_timing_plans_template.yaml")
    adapters = build_adapters_from_site_config(config)
    # C05：复用工厂装配出的共享 HallAudioManifest 音频端口，确保动作与离线语音双受理一致。
    audio = adapters.audio_port
    safety = (
        adapters.safety_port
        if isinstance(adapters.safety_port, SimSafetyAdapter)
        else SimSafetyAdapter()
    )
    kb = load_default_knowledge_base(allow_demo=True, model_dir=model_dir)
    queue = DualSourceQueueService(allowed_windows=[window.window_id for window in config.windows])
    traffic = SyntheticTraffic(config.site_id)
    return {
        "orchestrator_options": {
            "config": config,
            "approved_actions": load_approved_actions(config_dir / "approved_actions.yaml"),
            "motion_port": adapters.motion_port,
            "audio_port": audio,
            "nav_port": adapters.nav_port,
            "safety_port": safety,
            "signal_port": adapters.signal_port,
            "hall_kb_port": kb,
            "perception_port": traffic,
            "timing_advisor_port": traffic,
            "offline_timing_plans": plans,
        },
        "audit_store": store,
        "knowledge_base": kb,
        "queue_service": queue,
        "timing_plans": tuple(plans),
        "mode_label": "离线演示 · 模拟画面，大厅问答与叫号静音",
        "reset_simulated_estop": safety.reset_all_estop_and_alerts,
    }
